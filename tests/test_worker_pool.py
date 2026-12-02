"""后台更正 worker 池的调度与并发语义测试（直连 storage + 真实线程池，不走 HTTP）。

覆盖本次改造的核心保证：
1. 认领 SQL 的「跨接缝可并行、同接缝严格 FIFO、积压不占名额」；
2. 池容量恒为 2（插桩统计同时执行数峰值恰为 2）；
3. 重算失败的作业置 error/failed 并释放名额，同接缝后续单与其他接缝单继续推进；
4. 两单分开可行、合起来无解时，受控时序下先落库者 applied、后落库者
   在落库复核被 rejected（APPLY_TIME_JOINT_INFEASIBLE，负环权 -10）；
5. 全场重置后旧世代作业被围栏，编号重用也不触碰新场；
6. 启动恢复把残留 running 作业收尾。

运行：python3 -m pytest tests/test_worker_pool.py -v
"""

from __future__ import annotations

import time
from threading import Lock

import pytest

from app import config, storage
from app.solver import conflict_report
from app.worker import CorrectionWorkerPool


def _seed(tmp_path, monkeypatch, projectors, seams, fault_hook: bool = False):
    """把 storage 指向每个测试独立的临时库并建表/录场景。"""
    db_path = tmp_path / "worker-pool.db"
    monkeypatch.setattr(config, "DB_PATH", str(db_path))
    monkeypatch.setattr(config, "FAULT_HOOK_ENABLED", fault_hook)
    storage.init_db()
    storage.add_projectors(
        [{"machine_no": no, "lo": lo, "hi": hi} for no, (lo, hi) in projectors.items()]
    )
    storage.add_seams(seams)
    return db_path


def _wait_correction(cid: int, timeout: float = 10.0) -> dict:
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        last = storage.get_correction(cid)
        if last["status"] in {"applied", "rejected", "failed"}:
            return last
        time.sleep(0.02)
    raise AssertionError(f"correction {cid} 未到终态: {last}")


def _job_by_ref(ref_id: int) -> dict:
    for j in storage.list_jobs():
        if j["ref_id"] == ref_id:
            return j
    raise AssertionError(f"找不到 ref_id={ref_id} 的作业")


# 并行/HoL 场景：A 组件机1-2（接缝1），B 组件机3-4（接缝2），互不共享机台。
PARALLEL_PROJECTORS = {1: (0, 1000), 2: (0, 1000), 3: (0, 1000), 4: (0, 1000)}
PARALLEL_SEAMS = [
    {"a": 1, "b": 2, "dmin": -100, "dmax": 100},  # id=1 接缝 A
    {"a": 3, "b": 4, "dmin": -100, "dmax": 100},  # id=2 接缝 B
]


def test_claim_schedule_cross_seam_parallel_and_per_seam_fifo(tmp_path, monkeypatch):
    _seed(tmp_path, monkeypatch, PARALLEL_PROJECTORS, PARALLEL_SEAMS)

    a1 = storage.submit_correction(1, 0, 20, reason="A1")
    a2 = storage.submit_correction(1, 10, 30, reason="A2")
    a3 = storage.submit_correction(1, 20, 40, reason="A3")
    b1 = storage.submit_correction(2, 0, 15, reason="B1")
    c_a1, c_a2, c_a3, c_b1 = (
        a1["correction"]["id"], a2["correction"]["id"], a3["correction"]["id"], b1["correction"]["id"],
    )

    # 第一个名额给最老的 A1。
    j_a1 = storage.claim_next_job()
    assert j_a1["ref_id"] == c_a1 and j_a1["epoch"] == 1
    # 第二个名额必须越过 A2/A3（同接缝有未终结的 A1），选到另一接缝的 B1。
    j_b1 = storage.claim_next_job()
    assert j_b1["ref_id"] == c_b1
    # A2/A3 仍被 FIFO 闸门挡住，当前无可认领作业。
    assert storage.claim_next_job() is None

    # A1 落库后，A2 才允许认领；顺序必须是 A1→A2→A3。
    assert storage.execute_correction_job(j_a1)["outcome"] == "applied"
    j_a2 = storage.claim_next_job()
    assert j_a2["ref_id"] == c_a2
    assert storage.execute_correction_job(j_a2)["outcome"] == "applied"
    j_a3 = storage.claim_next_job()
    assert j_a3["ref_id"] == c_a3
    assert storage.execute_correction_job(j_a3)["outcome"] == "applied"
    assert storage.claim_next_job() is None

    # B1 此前已认领（在另一槽位语义下与 A1 并行），现在执行落库。
    assert storage.execute_correction_job(j_b1)["outcome"] == "applied"

    seam_a = storage.get_seam(1)
    seam_b = storage.get_seam(2)
    assert (seam_a["dmin"], seam_a["dmax"], seam_a["version"]) == (20, 40, 4)  # v1 + 3 次应用
    assert (seam_b["dmin"], seam_b["dmax"], seam_b["version"]) == (0, 15, 2)
    assert all(storage.get_correction(c)["status"] == "applied" for c in (c_a1, c_a2, c_a3, c_b1))


def test_pool_never_exceeds_two_concurrent_jobs(tmp_path, monkeypatch):
    _seed(tmp_path, monkeypatch, PARALLEL_PROJECTORS, PARALLEL_SEAMS)
    corr_ids = []
    for seam_id, lo, hi in [
        (1, 0, 10), (1, 5, 15),   # 接缝 A 的两单（FIFO 串行为两波）
        (2, 0, 10), (2, 5, 15),   # 接缝 B 的两单
    ]:
        corr_ids.append(storage.submit_correction(seam_id, lo, hi, reason="cap")["correction"]["id"])

    orig_execute = storage.execute_correction_job
    meter = {"active": 0, "max": 0}
    meter_lock = Lock()

    def metered(job):
        with meter_lock:
            meter["active"] += 1
            meter["max"] = max(meter["max"], meter["active"])
        time.sleep(0.2)  # 放大并发窗口，使峰值可被观测
        try:
            return orig_execute(job)
        finally:
            with meter_lock:
                meter["active"] -= 1

    monkeypatch.setattr(storage, "execute_correction_job", metered)

    pool = CorrectionWorkerPool(concurrency=2, poll_interval=0.01)
    pool.start()
    try:
        for cid in corr_ids:
            assert _wait_correction(cid, timeout=15)["status"] == "applied"
        deadline = time.time() + 2
        while time.time() < deadline and pool.status()["active_jobs"]:
            time.sleep(0.02)
        st = pool.status()
        assert st["workers_alive"] == 2 and st["active_jobs"] == []
    finally:
        pool.stop(timeout=5)

    assert meter["max"] == 2, f"并发执行峰值应为 2，实测 {meter['max']}"


def test_failed_job_releases_slot_and_queues_advance(tmp_path, monkeypatch):
    projectors = {1: (0, 100), 2: (0, 100), 3: (0, 100), 4: (0, 100)}
    seams = [
        {"a": 1, "b": 2, "dmin": 0, "dmax": 10},  # 接缝1
        {"a": 3, "b": 4, "dmin": 0, "dmax": 10},  # 接缝2
    ]
    _seed(tmp_path, monkeypatch, projectors, seams, fault_hook=True)

    # F1：接缝1 上注入失败的作业；F2：同接缝后续正常单（必须等 F1 终态）；
    # F3：另一接缝的正常单（应在第二个名额并行推进）。
    f1 = storage.submit_correction(1, 0, 5, inject_fault=True, reason="fault")
    f2 = storage.submit_correction(1, 1, 6, reason="after-fault-same-seam")
    f3 = storage.submit_correction(2, 0, 5, reason="other-seam")
    c_f1, c_f2, c_f3 = f1["correction"]["id"], f2["correction"]["id"], f3["correction"]["id"]

    pool = CorrectionWorkerPool(concurrency=2, poll_interval=0.01)
    pool.start()
    try:
        r1 = _wait_correction(c_f1)
        r2 = _wait_correction(c_f2)
        r3 = _wait_correction(c_f3)
        deadline = time.time() + 2
        while time.time() < deadline and pool.status()["active_jobs"]:
            time.sleep(0.02)
        status = pool.status()
    finally:
        pool.stop(timeout=5)

    assert r1["status"] == "failed", r1
    j1 = _job_by_ref(c_f1)
    assert j1["status"] == "error" and "injected recompute fault" in (j1["error"] or "")
    assert r2["status"] == "applied", r2
    assert r3["status"] == "applied", r3
    assert status["active_jobs"] == []  # 失败作业没有占住名额
    assert status["stats"]["error"] >= 1
    seam1 = storage.get_seam(1)
    seam2 = storage.get_seam(2)
    assert (seam1["dmin"], seam1["dmax"], seam1["version"]) == (1, 6, 2)
    assert (seam2["dmin"], seam2["dmax"], seam2["version"]) == (0, 5, 2)


# 互斥场景：A 改接缝1(1→2) 为等式 x2-x1=20；B 改接缝2(2→3) 为等式 x3-x2=0；
# 接缝3(3→1) 保持 [-10,10]，且机号1 已发固定 50。
# 分开均可行（A 解 (50,70,60)；B 解 (50,60,60)），合起来负环权 -10。
MUTEX_PROJECTORS = {1: (0, 100), 2: (0, 100), 3: (0, 100)}
MUTEX_SEAMS = [
    {"a": 1, "b": 2, "dmin": -100, "dmax": 100},  # id=1 = S_A
    {"a": 2, "b": 3, "dmin": -100, "dmax": 100},  # id=2 = S_B
    {"a": 3, "b": 1, "dmin": -10, "dmax": 10},    # id=3 = 闭合边
]


def test_joint_infeasible_later_persist_is_rejected(tmp_path, monkeypatch):
    _seed(tmp_path, monkeypatch, MUTEX_PROJECTORS, MUTEX_SEAMS)
    order = storage.dispatch_order(1, 50)
    assert order["dispatch_gear"] == 50

    # A 快（0.3s）先落库；B 慢（0.9s）后落库 → B 落库复核时看到 A，联合无解。
    a = storage.submit_correction(1, 20, 20, recompute_delay_seconds=0.3, reason="mutex-A-fast")
    b = storage.submit_correction(2, 0, 0, recompute_delay_seconds=0.9, reason="mutex-B-slow")
    c_a, c_b = a["correction"]["id"], b["correction"]["id"]

    pool = CorrectionWorkerPool(concurrency=2, poll_interval=0.01)
    pool.start()
    try:
        ra = _wait_correction(c_a, timeout=15)
        rb = _wait_correction(c_b, timeout=15)
    finally:
        pool.stop(timeout=5)

    assert ra["status"] == "applied", ra
    assert rb["status"] == "rejected", rb
    assert rb["conflict"] is not None
    assert rb["conflict"]["cycle_total_weight"] < 0
    desc = " | ".join(e["constraint"] for e in rb["conflict"]["cycle"])
    assert "接缝#1" in desc and "接缝#2" in desc and "接缝#3" in desc
    jb = _job_by_ref(c_b)
    assert jb["status"] == "done"
    assert jb["result"]["applied"] is False
    assert jb["result"]["reason_code"] == "APPLY_TIME_JOINT_INFEASIBLE"

    # 先落库的 A 保留；后落库的 B 未落任何接缝改动。
    s1 = storage.get_seam(1)
    s2 = storage.get_seam(2)
    s3 = storage.get_seam(3)
    assert (s1["dmin"], s1["dmax"], s1["version"]) == (20, 20, 2)
    assert (s2["dmin"], s2["dmax"], s2["version"]) == (-100, 100, 1)
    assert (s3["dmin"], s3["dmax"], s3["version"]) == (-10, 10, 1)

    # 终态全场仍有共同解（A 单独 + 原 S2/S3 + 已发 50）。
    state = storage.state_snapshot()
    from app.solver import Projector as P, Seam as S
    ps = [P(p["machine_no"], p["lo"], p["hi"]) for p in state["projectors"]]
    ss = [S(s["a"], s["b"], s["dmin"], s["dmax"], id=s["id"]) for s in state["seams"]]
    fixed = {o["machine_no"]: o["dispatch_gear"] for o in state["orders"]}
    assert conflict_report(ps, ss, fixed) is None


def test_reset_epoch_fences_stale_job_even_when_ids_reuse(tmp_path, monkeypatch):
    _seed(tmp_path, monkeypatch, {1: (0, 100), 2: (0, 100)},
          [{"a": 1, "b": 2, "dmin": 0, "dmax": 10}])  # 旧场接缝 id=1

    old = storage.submit_correction(1, 5, 5, reason="old-generation")
    old_job = old["job"]
    assert old_job["epoch"] == 1

    # 全场重置：世代 +1，所有行与自增序列清空。
    new_epoch = storage.reset_all()
    assert new_epoch == 2

    # 新场重建，机号/接缝/工单/更正/作业 id 全部从 1 重用。
    storage.add_projectors([{"machine_no": 1, "lo": 0, "hi": 200},
                            {"machine_no": 2, "lo": 0, "hi": 200}])
    storage.add_seams([{"a": 1, "b": 2, "dmin": -3, "dmax": 3}])
    new_order = storage.dispatch_order(1, 100)
    assert new_order["id"] == 1 and new_order["order_no"] == "WO-0001" and new_order["dispatch_gear"] == 100

    new_corr = storage.submit_correction(1, 1, 2, reason="new-generation")
    new_job = new_corr["job"]
    assert new_corr["correction"]["id"] == 1
    assert new_job["id"] == 1 and new_job["epoch"] == 2  # 编号重用

    # 旧 worker 持有的认领快照（epoch=1）现在才执行：入口围栏，不写任何行。
    fenced = storage.execute_correction_job(old_job)
    assert fenced["outcome"] == "fenced"

    # 新场自己的作业正常落库。
    applied = storage.execute_correction_job(new_job)
    assert applied["outcome"] == "applied"
    seam = storage.get_seam(1)
    assert (seam["dmin"], seam["dmax"], seam["version"]) == (1, 2, 2)

    # 作业表里只有新场作业（旧行已被重置删除），且其结果是新作业的 applied。
    jobs = storage.list_jobs()
    assert len(jobs) == 1 and jobs[0]["id"] == 1 and jobs[0]["epoch"] == 2
    assert jobs[0]["result"]["applied"] is True


def test_recover_interrupted_jobs_marks_running_terminal(tmp_path, monkeypatch):
    _seed(tmp_path, monkeypatch, {1: (0, 100)}, [])  # 无接缝也可建表
    conn = storage.connect()
    try:
        ts = storage.now_ts()
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO corrections(correction_no, target_seam_id, new_a, new_b, new_dmin, new_dmax, "
            "status, before_json, after_json, created_at, decided_at) "
            "VALUES('CR-9001',1,1,2,0,10,'applying','{}','{}',?,?)", (ts, ts),
        )
        cid = int(conn.execute("SELECT last_insert_rowid() AS x").fetchone()["x"])
        conn.execute(
            "INSERT INTO jobs(job_type, ref_id, status, payload, epoch, created_at, started_at) "
            "VALUES('correction_apply',?,'running','{}',1,?,?)", (cid, ts, ts),
        )
        conn.commit()
    finally:
        conn.close()

    recovered = storage.recover_interrupted_jobs()
    assert recovered == 1
    job = _job_by_ref(cid)
    assert job["status"] == "error" and "重启" in (job["error"] or "")
    assert storage.get_correction(cid)["status"] == "failed"
