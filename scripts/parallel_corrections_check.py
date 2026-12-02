#!/usr/bin/env python3
"""后台更正并发语义的真实 HTTP 实测脚本（针对正在运行的 uvicorn / Docker Compose）。

覆盖本次需求的全部关键行为，并对每个断言给出实测时序：

  阶段 1  不同接缝并行 + 全局最多 2 单 + 一条接缝的积压不占另一接缝名额
          + 同一接缝严格按入队顺序生效 + 重算期间领单/报工照常；
  阶段 2  两单分开可行、合起来无解：快单先落库 applied，慢单落库复核被 rejected；
  阶段 3  反向时序（另一接缝先落库）：同样「先落库保留、后落库退回」；
  阶段 4  全场重置后，仍在重算的旧作业被世代围栏丢弃；新场 id 全部重用也不受影响；
  阶段 5  失败作业释放名额（需服务端 DOME_FAULT_HOOK=true，否则跳过并提示）；
  阶段 6  GET /api/worker/status 名额/线程/统计核对。

用法：
    python3 scripts/parallel_corrections_check.py --base-url http://127.0.0.1:8000
（脚本只依赖标准库；终态用 app.solver 独立复核。）
"""

from __future__ import annotations

import argparse
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))  # dome_client
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # app

from dome_client import HttpError, get, post, wait_health  # noqa: E402
from app.solver import Projector, Seam, conflict_report  # noqa: E402

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name} {detail}")


def section(title: str) -> None:
    print("\n" + "=" * 84)
    print(title)
    print("=" * 84)


def reset(base: str) -> int:
    try:
        _, resp = post("/api/admin/reset", {"confirm": True}, base_url=base)
        return int(resp.get("field_epoch", 0))
    except HttpError as exc:
        if exc.status == 403:
            raise SystemExit("服务未启用 DOME_ENABLE_RESET=true，本脚本需要重置接口") from exc
        raise


def setup_field(base: str, projectors: list[dict], seams: list[dict]) -> None:
    s, r = post("/api/projectors/bulk", {"projectors": projectors}, base_url=base)
    assert s == 201, f"projectors setup failed: {s} {r}"
    s, r = post("/api/seams/bulk", {"seams": seams}, base_url=base)
    assert s == 201, f"seams setup failed: {s} {r}"


def submit_corr(base: str, seam_id: int, body: dict, expect: int = 202) -> dict:
    s, r = post(f"/api/seams/{seam_id}/corrections", body, base_url=base, timeout=30)
    assert s == expect, f"POST corrections seam={seam_id} body={body} -> HTTP {s}: {r}"
    return r


def wait_correction(base: str, cid: int, timeout: float = 15.0) -> dict:
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        _, resp = get(f"/api/corrections/{cid}", base_url=base, timeout=5)
        last = resp["correction"]
        if last["status"] in {"applied", "failed", "rejected"}:
            return last
        time.sleep(0.03)
    return last


def wait_job_status(base: str, job_id: int, status: str, timeout: float = 8.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        _, resp = get("/api/jobs", base_url=base, timeout=5)
        for j in resp.get("jobs", []):
            if j["id"] == job_id:
                if j["status"] == status or j["status"] in {"done", "error"}:
                    return j
        time.sleep(0.02)
    raise AssertionError(f"job {job_id} 未进入 {status}")


class JobTimeline:
    """高频轮询 /api/jobs，记录每个作业首次 running / 终态的单调时钟时刻与并发峰值。"""

    def __init__(self, base: str, interval: float = 0.02) -> None:
        self.base = base
        self.interval = interval
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.lock = threading.Lock()
        self.running_since: dict[int, float] = {}
        self.terminal_at: dict[int, float] = {}
        self.max_running = 0
        self.samples = 0

    def start(self) -> "JobTimeline":
        self._thread = threading.Thread(target=self._run, name="job-timeline", daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                _, resp = get("/api/jobs", base_url=self.base, timeout=5)
                now = time.monotonic()
                running = 0
                with self.lock:
                    for j in resp.get("jobs", []):
                        jid, st = j["id"], j["status"]
                        if st == "running":
                            running += 1
                            self.running_since.setdefault(jid, now)
                        elif st in {"done", "error"}:
                            self.terminal_at.setdefault(jid, now)
                    self.max_running = max(self.max_running, running)
                    self.samples += 1
            except Exception:
                pass
            self._stop.wait(self.interval)

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "running_since": dict(self.running_since),
                "terminal_at": dict(self.terminal_at),
                "max_running": self.max_running,
                "samples": self.samples,
            }


def final_feasible(base: str) -> tuple[bool, str]:
    _, state = get("/api/state", base_url=base)
    ps = [Projector(p["machine_no"], p["lo"], p["hi"]) for p in state["projectors"]]
    ss = [Seam(s["a"], s["b"], s["dmin"], s["dmax"], id=s["id"]) for s in state["seams"]]
    fixed = {o["machine_no"]: o["dispatch_gear"] for o in state["orders"]}
    conflict = conflict_report(ps, ss, fixed)
    if conflict is None:
        return True, ""
    return False, json_dumps(conflict)


def json_dumps(obj: object) -> str:
    import json
    return json.dumps(obj, ensure_ascii=False)[:400]


def phase_parallel(base: str, concurrency: int) -> None:
    section("阶段 1/6 · 跨接缝并行 + 2 名额上限 + 同接缝 FIFO + 队头不阻塞 + 重算中领单报工")
    reset(base)
    setup_field(
        base,
        projectors=[
            {"machine_no": 1, "lo": 0, "hi": 1000}, {"machine_no": 2, "lo": 0, "hi": 1000},
            {"machine_no": 3, "lo": 0, "hi": 1000}, {"machine_no": 4, "lo": 0, "hi": 1000},
            {"machine_no": 5, "lo": 0, "hi": 1000}, {"machine_no": 6, "lo": 0, "hi": 1000},
        ],
        seams=[
            {"a": 1, "b": 2, "dmin": -100, "dmax": 100},  # 接缝 A = id1
            {"a": 3, "b": 4, "dmin": -100, "dmax": 100},  # 接缝 B = id2
            {"a": 5, "b": 6, "dmin": -100, "dmax": 100},  # 接缝 C = id3
        ],
    )
    print("  场景：A(机1-2) 上连续 3 单 A1(慢1.5s)->A2(0.5s)->A3(0.5s)；"
          "B(机3-4) 一单 0.4s；C(机5-6) 一单 0.4s；彼此机台不相交。")

    tl = JobTimeline(base).start()
    t0 = time.monotonic()
    r_a1 = submit_corr(base, 1, {"dmin": 0, "dmax": 20, "recompute_delay_seconds": 1.5, "reason": "P-A1 慢队首"})
    r_a2 = submit_corr(base, 1, {"dmin": 10, "dmax": 30, "recompute_delay_seconds": 0.5, "reason": "P-A2 排队"})
    r_a3 = submit_corr(base, 1, {"dmin": 20, "dmax": 40, "recompute_delay_seconds": 0.5, "reason": "P-A3 排队"})
    r_b = submit_corr(base, 2, {"dmin": 0, "dmax": 15, "recompute_delay_seconds": 0.4, "reason": "P-B 另一接缝"})
    r_c = submit_corr(base, 3, {"dmin": 0, "dmax": 15, "recompute_delay_seconds": 0.4, "reason": "P-C 第三接缝"})
    submitted = time.monotonic() - t0
    ids = {
        "A1": (r_a1["correction"]["id"], r_a1["job"]["id"]),
        "A2": (r_a2["correction"]["id"], r_a2["job"]["id"]),
        "A3": (r_a3["correction"]["id"], r_a3["job"]["id"]),
        "B": (r_b["correction"]["id"], r_b["job"]["id"]),
        "C": (r_c["correction"]["id"], r_c["job"]["id"]),
    }

    # 重算窗口内立即领单 + 报工（机号1 属 A 组件，A1 正在慢算）。
    t_disp = time.monotonic()
    s, dr = post("/api/orders/dispatch", {"machine_no": 1, "current_level": 500}, base_url=base, timeout=10)
    disp_ms = (time.monotonic() - t_disp) * 1000
    check("重算期间领单照常 201（不等待更正算完）", s == 201 and dr["order"]["dispatch_gear"] == 500,
          f"HTTP {s} {dr}")
    check(f"领单往返 {disp_ms:.0f}ms，远小于 1.5s 慢重算", disp_ms < 1000, f"{disp_ms:.0f}ms")
    s, cr = post("/api/orders/complete", {"machine_no": 1}, base_url=base, timeout=10)
    check("重算期间报工照常 200 completed", s == 200 and cr["order"]["status"] == "completed", f"{s} {cr}")

    finals = {name: wait_correction(base, cid, timeout=15) for name, (cid, _jid) in ids.items()}
    elapsed = time.monotonic() - t0
    tl.stop()
    snap = tl.snapshot()
    rs, ta = snap["running_since"], snap["terminal_at"]

    check("5 单全部 applied", all(c["status"] == "applied" for c in finals.values()),
          json_dumps({k: v["status"] for k, v in finals.items()}))

    _, seams_resp = get("/api/seams", base_url=base)
    seams_by_id = {s["id"]: s for s in seams_resp["seams"]}
    check("接缝 A 最终为最后一单 A3 的 [20,40] version=4（三次应用按序累积）",
          (seams_by_id[1]["dmin"], seams_by_id[1]["dmax"], seams_by_id[1]["version"]) == (20, 40, 4),
          str(seams_by_id[1]))
    check("接缝 B=[0,15] v2、C=[0,15] v2 先算完先落库",
          (seams_by_id[2]["dmin"], seams_by_id[2]["dmax"], seams_by_id[2]["version"]) == (0, 15, 2)
          and (seams_by_id[3]["dmin"], seams_by_id[3]["dmax"], seams_by_id[3]["version"]) == (0, 15, 2),
          f"B={seams_by_id[2]} C={seams_by_id[3]}")

    jid = {name: j for name, (_c, j) in ids.items()}
    # 并发上限：轮询观测到的 running 峰值恰为 2，且从不超过配置名额。
    check(f"观测到的同时 running 作业峰值 = 2（采样 {snap['samples']} 次）",
          snap["max_running"] == concurrency, f"max_running={snap['max_running']}")
    check("轮询期间从未观测到超过名额的并发", snap["max_running"] <= concurrency)

    # 跨接缝并行 + 队头不阻塞：B/C 的运行区间与慢 A1 重叠，且 B 在 A2 首次运行前就已终态。
    a1j, a2j, a3j, b_j, c_j = jid["A1"], jid["A2"], jid["A3"], jid["B"], jid["C"]
    overlap_b = rs.get(b_j, 0) < ta.get(a1j, 0) and rs.get(a1j, 0) < ta.get(b_j, 0)
    overlap_c = rs.get(c_j, 0) < ta.get(a1j, 0) and rs.get(a1j, 0) < ta.get(c_j, 0)
    check("B 与慢 A1 时间区间重叠（不同接缝真并行）", overlap_b,
          f"rs={ {k: round(v - t0, 2) for k, v in rs.items()} } ta={ {k: round(v - t0, 2) for k, v in ta.items()} }")
    check("C 也在 A1 算完前落库（第二名额未被 A 积压占用）", overlap_c)
    check("B 在同接缝后续 A2 开始运行之前已完成（积压不占名额）",
          ta.get(b_j, 0) < rs.get(a2j, float("inf")) - 0.05,
          f"B_done={ta.get(b_j):.2f} A2_start={rs.get(a2j):.2f}")

    # 同接缝 FIFO：A1→A2→A3 的终态时刻严格递增（每单自带 0.5s 延时，间隔清晰）。
    order_ok = ta.get(a1j, 0) < ta.get(a2j, 0) < ta.get(a3j, 0)
    check("同一接缝 A1→A2→A3 按入队顺序到达终态", order_ok,
          f"terminal offsets: A1={ta.get(a1j,0)-t0:.2f} A2={ta.get(a2j,0)-t0:.2f} A3={ta.get(a3j,0)-t0:.2f}")

    serial_sum = 1.5 + 0.5 + 0.5 + 0.4 + 0.4
    print(f"  提交 5 单往返合计 {submitted*1000:.0f}ms；阶段总墙钟 {elapsed:.2f}s；"
          f"若单线程串行仅延时合计就需 {serial_sum:.1f}s")
    check(f"并行墙钟 {elapsed:.2f}s 显著小于串行延时和 {serial_sum:.1f}s",
          elapsed < serial_sum - 0.4, f"elapsed={elapsed:.2f}")

    ok, detail = final_feasible(base)
    check("阶段终态全场约束复核通过（含重算期间所领机号1=500 工单）", ok, detail)


MUTEX_PROJECTORS = [
    {"machine_no": 1, "lo": 0, "hi": 100},
    {"machine_no": 2, "lo": 0, "hi": 100},
    {"machine_no": 3, "lo": 0, "hi": 100},
]
MUTEX_SEAMS = [
    {"a": 1, "b": 2, "dmin": -100, "dmax": 100},  # id1 = S_A，更正为 x2-x1=20
    {"a": 2, "b": 3, "dmin": -100, "dmax": 100},  # id2 = S_B，更正为 x3-x2=0
    {"a": 3, "b": 1, "dmin": -10, "dmax": 10},    # id3 = 闭合边
]


def _mutex_round(base: str, fast_target: int, fast_body: dict, slow_target: int, slow_body: dict,
                 fast_name: str, slow_name: str) -> None:
    """一轮互斥：fast 单延时 0.3 先落库，slow 单延时 1.3 后落库。"""
    reset(base)
    setup_field(base, MUTEX_PROJECTORS, MUTEX_SEAMS)
    s, d = post("/api/orders/dispatch", {"machine_no": 1, "current_level": 50}, base_url=base)
    assert s == 201 and d["order"]["dispatch_gear"] == 50, f"mutex dispatch: {s} {d}"

    # 提交闸门必须分别放行（分开可行）。
    r_fast = submit_corr(base, fast_target, {**fast_body, "recompute_delay_seconds": 0.3})
    r_slow = submit_corr(base, slow_target, {**slow_body, "recompute_delay_seconds": 1.3})
    c_fast, j_fast = r_fast["correction"]["id"], r_fast["job"]["id"]
    c_slow, j_slow = r_slow["correction"]["id"], r_slow["job"]["id"]
    print(f"  {fast_name}(seam#{fast_target}, 0.3s 先落库) cid={c_fast} job={j_fast}；"
          f"{slow_name}(seam#{slow_target}, 1.3s 后落库) cid={c_slow} job={j_slow}")

    round_t0 = time.monotonic()
    tl = JobTimeline(base).start()
    cf = wait_correction(base, c_fast, timeout=10)
    cs = wait_correction(base, c_slow, timeout=10)
    time.sleep(0.06)  # 给轮询采样器一个窗口记录终态
    tl.stop()
    snap = tl.snapshot()
    fast_done = snap["terminal_at"].get(j_fast)
    slow_done = snap["terminal_at"].get(j_slow)
    print(f"  作业终态轮询时刻（相对本轮提交后计时起点，秒）："
          f"fast job={fast_done - round_t0 if fast_done else float('nan'):.2f}s；"
          f"slow job={slow_done - round_t0 if slow_done else float('nan'):.2f}s；"
          f"观测并发峰值={snap['max_running']}")

    check(f"[{fast_name}] 先落库单 status=applied", cf["status"] == "applied", f"status={cf['status']}")
    check(f"[{slow_name}] 后落库单 status=rejected（落库联合复核退回）", cs["status"] == "rejected",
          f"status={cs['status']} reason={cs.get('reject_reason')}")
    conflict = cs.get("conflict") or {}
    check(f"[{slow_name}] 退回携带负环解释且环权<0（实测 {conflict.get('cycle_total_weight')}）",
          conflict.get("cycle_total_weight") is not None and conflict["cycle_total_weight"] < 0,
          json_dumps(conflict))
    desc = " | ".join(e.get("constraint", "") for e in conflict.get("cycle", []))
    check(f"[{slow_name}] 冲突环同时引用两条被更正接缝与闭合边",
          "接缝#1" in desc and "接缝#2" in desc and "接缝#3" in desc, desc[:300])

    _, jobs_resp = get("/api/jobs", base_url=base)
    slow_job = next((j for j in jobs_resp["jobs"] if j["id"] == j_slow), None)
    check(f"[{slow_name}] 作业 done 且 result.reason_code=APPLY_TIME_JOINT_INFEASIBLE",
          slow_job is not None and slow_job["status"] == "done"
          and (slow_job.get("result") or {}).get("reason_code") == "APPLY_TIME_JOINT_INFEASIBLE",
          json_dumps(slow_job))

    _, seams_resp = get("/api/seams", base_url=base)
    by_id = {s["id"]: s for s in seams_resp["seams"]}
    if fast_target == 1:
        check("先落库的 S_A=[20,20] v2 保留",
              (by_id[1]["dmin"], by_id[1]["dmax"], by_id[1]["version"]) == (20, 20, 2), str(by_id[1]))
        check("被退回的 S_B 仍为 [-100,100] v1（后落库结果未生效）",
              (by_id[2]["dmin"], by_id[2]["dmax"], by_id[2]["version"]) == (-100, 100, 1), str(by_id[2]))
    else:
        check("先落库的 S_B=[0,0] v2 保留",
              (by_id[2]["dmin"], by_id[2]["dmax"], by_id[2]["version"]) == (0, 0, 2), str(by_id[2]))
        check("被退回的 S_A 仍为 [-100,100] v1（后落库结果未生效）",
              (by_id[1]["dmin"], by_id[1]["dmax"], by_id[1]["version"]) == (-100, 100, 1), str(by_id[1]))
    check("闭合边 S3 始终 [-10,10] v1",
          (by_id[3]["dmin"], by_id[3]["dmax"], by_id[3]["version"]) == (-10, 10, 1), str(by_id[3]))

    ok, detail = final_feasible(base)
    check("互斥落库后终态满足全部当前公差与已发工单（先落库结果自洽）", ok, detail)

    # 直接用求解器复核场景设计：A、B 分开各自可行，合起来负环权恰为 -10。
    ps = [Projector(p["machine_no"], p["lo"], p["hi"]) for p in MUTEX_PROJECTORS]
    s_base_a = Seam(1, 2, -100, 100, id=1)
    s_base_b = Seam(2, 3, -100, 100, id=2)
    s3 = Seam(3, 1, -10, 10, id=3)
    a_prop = Seam(1, 2, 20, 20, id=1)
    b_prop = Seam(2, 3, 0, 0, id=2)
    check("求解器独立复核：A 单独可行",
          conflict_report(ps, [a_prop, s_base_b, s3], {1: 50}) is None)
    check("求解器独立复核：B 单独可行",
          conflict_report(ps, [s_base_a, b_prop, s3], {1: 50}) is None)
    joint = conflict_report(ps, [a_prop, b_prop, s3], {1: 50})
    check(f"求解器独立复核：A+B 合起来无解（负环权 {joint and joint.get('cycle_total_weight')}）",
          joint is not None and joint["cycle_total_weight"] == -10, json_dumps(joint))


def phase_mutex(base: str) -> None:
    section("阶段 2/6 · 两单互斥（A 快先落库）：分开可行、合起来无解 → B 后落库退回")
    _mutex_round(
        base,
        fast_target=1, fast_body={"dmin": 20, "dmax": 20}, fast_name="A: S1→[20,20]",
        slow_target=2, slow_body={"dmin": 0, "dmax": 0}, slow_name="B: S2→[0,0]",
    )
    section("阶段 3/6 · 两单互斥反向时序（B 快先落库）：退回的是 A，先落库的 B 保留")
    _mutex_round(
        base,
        fast_target=2, fast_body={"dmin": 0, "dmax": 0}, fast_name="B: S2→[0,0]",
        slow_target=1, slow_body={"dmin": 20, "dmax": 20}, slow_name="A: S1→[20,20]",
    )


def phase_reset_fencing(base: str) -> None:
    section("阶段 4/6 · 全场重置世代围栏：旧作业算完也不能动新场（即使 id 重用）")
    epoch_before = reset(base)
    setup_field(base,
                projectors=[{"machine_no": 1, "lo": 0, "hi": 100},
                            {"machine_no": 2, "lo": 0, "hi": 100}],
                seams=[{"a": 1, "b": 2, "dmin": 0, "dmax": 10}])
    _, st = get("/api/state", base_url=base)
    epoch_field_old = st["field_epoch"]
    print(f"  旧场就绪：field_epoch={epoch_field_old}，接缝#1 [0,10] v1")

    t_old = time.monotonic()
    r_old = submit_corr(base, 1, {"dmin": 5, "dmax": 5, "recompute_delay_seconds": 1.6,
                                   "reason": "OLD-GENERATION 慢作业"})
    old_cid, old_jid = r_old["correction"]["id"], r_old["job"]["id"]
    assert r_old["job"]["epoch"] == epoch_field_old
    wait_job_status(base, old_jid, "running")
    print(f"  旧作业 cid={old_cid} job={old_jid} epoch={epoch_field_old} 已进入 running（1.6s 延时中）")

    # 全场重置：世代 +1，全部表清空、自增序列复位。
    reset_resp_epoch = reset(base)
    check("重置返回的新世代 = 旧世代 +1", reset_resp_epoch == epoch_field_old + 1,
          f"old={epoch_field_old} new={reset_resp_epoch}")
    _, st_empty = get("/api/state", base_url=base)
    check("重置后全场为空且世代已推进",
          st_empty["projectors"] == [] and st_empty["seams"] == [] and st_empty["orders"] == []
          and st_empty["corrections"] == [] and st_empty["jobs"] == []
          and st_empty["field_epoch"] == reset_resp_epoch, f"epoch={st_empty.get('field_epoch')}")

    # 重建新场：机号/接缝/工单/更正/作业编号全部从 1 重新开始。
    setup_field(base,
                projectors=[{"machine_no": 1, "lo": 0, "hi": 200},
                            {"machine_no": 2, "lo": 0, "hi": 200}],
                seams=[{"a": 1, "b": 2, "dmin": -3, "dmax": 3}])
    s, ro = post("/api/orders/dispatch", {"machine_no": 1, "current_level": 100}, base_url=base)
    check("新场机号1 领单成功且 id/order_no 重用为 1 / WO-0001，档位 100",
          s == 201 and ro["order"]["id"] == 1 and ro["order"]["order_no"] == "WO-0001"
          and ro["order"]["dispatch_gear"] == 100, f"{s} {ro}")

    r_new = submit_corr(base, 1, {"dmin": 1, "dmax": 2, "recompute_delay_seconds": 0,
                                  "reason": "NEW-GENERATION"})
    new_cid, new_jid = r_new["correction"]["id"], r_new["job"]["id"]
    check("新场更正/作业编号重用为 cid=1/job=1 且盖新世代",
          new_cid == 1 and new_jid == 1 and r_new["job"]["epoch"] == reset_resp_epoch,
          f"cid={new_cid} jid={new_jid} epoch={r_new['job'].get('epoch')}")
    new_corr = wait_correction(base, new_cid, timeout=8)
    check("新场更正正常 applied（新池名额未被旧睡眠作业之外的因素阻塞）",
          new_corr["status"] == "applied", f"status={new_corr['status']}")
    _, seam_new = get("/api/seams/1", base_url=base)
    check("新接缝已按新更正落为 [1,2] v2",
          (seam_new["seam"]["dmin"], seam_new["seam"]["dmax"], seam_new["seam"]["version"]) == (1, 2, 2),
          str(seam_new["seam"]))

    # 等旧作业 1.6s 延时走完并留出落库/围栏余量。
    remain = max(0.0, (t_old + 2.8) - time.monotonic())
    time.sleep(remain + 0.4)

    _, state = get("/api/state", base_url=base)
    check("等待旧作业算完后，世代仍为新世代（没有再发生重置）",
          state["field_epoch"] == reset_resp_epoch, f"epoch={state['field_epoch']}")
    seams = state["seams"]
    check("新场接缝只有 1 条且仍为新更正 [1,2] v2（旧作业的 [5,5] 未写入）",
          len(seams) == 1 and seams[0]["id"] == 1
          and (seams[0]["dmin"], seams[0]["dmax"], seams[0]["version"]) == (1, 2, 2),
          json_dumps(seams))
    orders = state["orders"]
    check("新场工单仍是 WO-0001 机号1=100（旧作业失败/收尾未按 id 改写新工单无关行）",
          len(orders) == 1 and orders[0]["id"] == 1 and orders[0]["order_no"] == "WO-0001"
          and orders[0]["dispatch_gear"] == 100, json_dumps(orders))
    corrs = state["corrections"]
    check("更正表只剩新场 cid=1 且状态 applied、after=[1,2]",
          len(corrs) == 1 and corrs[0]["id"] == 1 and corrs[0]["status"] == "applied"
          and (corrs[0]["new_dmin"], corrs[0]["new_dmax"]) == (1, 2), json_dumps({k: corrs[0][k] for k in ('id','status','new_dmin','new_dmax')}))
    jobs = state["jobs"]
    check("作业表只剩新场 job=1 且 result.applied=true（旧作业终态未覆盖重用 id 的新作业）",
          len(jobs) == 1 and jobs[0]["id"] == 1 and jobs[0]["status"] == "done"
          and (jobs[0].get("result") or {}).get("applied") is True,
          json_dumps([{k: j[k] for k in ("id", "status", "epoch", "result", "error")} for j in jobs]))
    ok, detail = final_feasible(base)
    check("围栏后新场终态求解复核通过", ok, detail)
    print("  注：服务端日志中应出现 'fenced at apply time ... no rows touched' 围栏记录。")


def phase_fault(base: str, fault_enabled: bool) -> None:
    section("阶段 5/6 · 失败作业释放名额（故障注入）")
    if not fault_enabled:
        print("  ⏭️  服务端未启用 DOME_FAULT_HOOK=true，跳过故障注入实测。")
        print("     失败释放名额已由 tests/test_worker_pool.py::test_failed_job_releases_slot_and_queues_advance")
        print("     （进程内真实线程池 + 真实 error 落库）自动覆盖；如需本 HTTP 阶段，")
        print("     请以 DOME_FAULT_HOOK=true 启动服务后重跑本脚本。")
        return
    reset(base)
    setup_field(base,
                projectors=[{"machine_no": i, "lo": 0, "hi": 100} for i in range(1, 5)],
                seams=[{"a": 1, "b": 2, "dmin": 0, "dmax": 10},
                       {"a": 3, "b": 4, "dmin": 0, "dmax": 10}])
    f1 = submit_corr(base, 1, {"dmin": 0, "dmax": 5, "inject_fault": True,
                               "recompute_delay_seconds": 0, "reason": "FAULT 注入"})
    f2 = submit_corr(base, 1, {"dmin": 1, "dmax": 6, "recompute_delay_seconds": 0,
                               "reason": "故障后同接缝续单"})
    f3 = submit_corr(base, 2, {"dmin": 0, "dmax": 5, "recompute_delay_seconds": 0,
                               "reason": "故障期间另一接缝单"})
    c1, j1 = f1["correction"]["id"], f1["job"]["id"]
    c2, c3 = f2["correction"]["id"], f3["correction"]["id"]
    r1, r2, r3 = wait_correction(base, c1, 8), wait_correction(base, c2, 8), wait_correction(base, c3, 8)
    check("注入故障的作业更正单 status=failed", r1["status"] == "failed", f"status={r1['status']}")
    _, jobs_resp = get("/api/jobs", base_url=base)
    j1_row = next((j for j in jobs_resp["jobs"] if j["id"] == j1), None)
    check("故障作业 job=error 且 error 含 injected recompute fault",
          j1_row is not None and j1_row["status"] == "error"
          and "injected recompute fault" in (j1_row.get("error") or ""), json_dumps(j1_row))
    check("失败作业之后：同接缝 F2 仍按序 applied（名额释放、队列推进）", r2["status"] == "applied",
          f"status={r2['status']}")
    check("失败作业之后：另一接缝 F3 也 applied（第二名额/释放名额可用）", r3["status"] == "applied",
          f"status={r3['status']}")
    _, seams_resp = get("/api/seams", base_url=base)
    by_id = {s["id"]: s for s in seams_resp["seams"]}
    check("接缝1 终态为 F2 的 [1,6] v2（故障单未落库）",
          (by_id[1]["dmin"], by_id[1]["dmax"], by_id[1]["version"]) == (1, 6, 2), str(by_id[1]))
    check("接缝2 终态为 F3 的 [0,5] v2",
          (by_id[2]["dmin"], by_id[2]["dmax"], by_id[2]["version"]) == (0, 5, 2), str(by_id[2]))
    deadline = time.time() + 3
    st = {}
    while time.time() < deadline:
        _, w = get("/api/worker/status", base_url=base)
        st = w
        if not w.get("active_jobs"):
            break
        time.sleep(0.05)
    check("worker 池计数 error≥1 且当前无活跃作业（名额全部释放）",
          st.get("stats", {}).get("error", 0) >= 1 and st.get("active_jobs") == [], json_dumps(st))


def phase_worker_status(base: str, concurrency: int, fault_ran: bool) -> None:
    section("阶段 6/6 · GET /api/worker/status 池状态")
    s, w = get("/api/worker/status", base_url=base)
    print("  " + json_dumps(w))
    check("worker/status 200 且 concurrency=配置名额", s == 200 and w.get("concurrency") == concurrency,
          f"s={s} w={w}")
    check("两个 worker 线程均存活", w.get("workers_alive") == concurrency, f"workers_alive={w.get('workers_alive')}")
    check("收尾后无活跃作业、空闲名额=2", w.get("active_jobs") == [] and w.get("slots_free") == concurrency,
          json_dumps(w.get("active_jobs")))
    # 作业总数：阶段1 五单 + 互斥两轮各两单 + 围栏两单 = 11；
    # 故障阶段另提交三单（仅 fault_hook=true 时执行）。
    expected_claimed = 14 if fault_ran else 11
    check(f"累计认领计数与本次提交作业数一致（期望 ≥{expected_claimed}，"
          f"含阶段1 五单/互斥四单/围栏两单{'/故障三单' if fault_ran else '；故障阶段已跳过'}）",
          w.get("stats", {}).get("claimed", 0) >= expected_claimed, f"stats={w.get('stats')}")
    if not fault_ran:
        check("故障钩子关闭时统计中 error=0（未注入故障）", w.get("stats", {}).get("error", 0) == 0,
              f"stats={w.get('stats')}")


def main() -> int:
    ap = argparse.ArgumentParser(description="后台更正并行/互斥/围栏/失败 真实 HTTP 实测")
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--concurrency", type=int, default=2, help="服务端 DOME_WORKER_CONCURRENCY 的值")
    args = ap.parse_args()
    base = args.base_url

    print("=" * 84)
    print("后台更正并发语义实测：2 槽并行 · 同接缝 FIFO · 跨接缝先落库 · 互斥后落退回 · 重置围栏 · 失败释槽")
    print(f"服务：{base}（期望名额 {args.concurrency}）  文档：{base}/docs")
    print("=" * 84)
    wait_health(base)
    s, h = get("/api/health", base_url=base)
    print(f"GET /api/health → {s} epoch={h.get('field_epoch')} "
          f"worker_concurrency={h.get('worker_concurrency')} fault_hook={h.get('fault_hook_enabled')}")
    check("健康检查 200", s == 200 and h.get("ok") is True)
    check(f"服务端后台名额 = {args.concurrency}", h.get("worker_concurrency") == args.concurrency,
          f"actual={h.get('worker_concurrency')}")
    fault_enabled = bool(h.get("fault_hook_enabled"))

    phase_parallel(base, args.concurrency)
    phase_mutex(base)
    phase_reset_fencing(base)
    phase_fault(base, fault_enabled)
    phase_worker_status(base, args.concurrency, fault_enabled)

    print("\n" + "=" * 84)
    print(f"并行更正实测结束：通过 {PASS} 项，失败 {FAIL} 项。")
    if FAIL == 0:
        print("PARALLEL_CORRECTION_CHECK_PASSED")
    print("=" * 84)
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
