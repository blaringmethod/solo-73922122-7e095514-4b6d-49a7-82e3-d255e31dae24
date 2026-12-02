"""后台更正作业 worker 池（守护线程，全局最多 2 单同时重算）。

调度由 ``storage.claim_next_job()`` 的认领 SQL 保证：
- 池中有 ``WORKER_CONCURRENCY``（默认 2）个常驻线程，每个线程循环
  「认领一个可执行作业 → 执行到终态 → 再认领」，因此全局并发重算上限就是 2；
- 认领 SQL 对同一接缝做队首限制：同一接缝严格按入队顺序推进，
  其积压的后续更正停在 pending，不会占住另一条接缝的名额；
- 不同接缝的作业可被两个线程同时执行，先算完先落库；落库时的联合复核
  决定后落库的互斥单被退回；
- 作业执行的所有终态（applied / apply-time rejected / error / fenced）
  都在 storage 层落库，本线程随后立即回到认领循环 —— 失败作业同样释放名额。

领单/完工请求只读写已提交的接缝与工单，绝不等待本池。
"""

from __future__ import annotations

import logging
import threading
from typing import Any, Optional

from . import config, storage

log = logging.getLogger("dome.worker")


class CorrectionWorkerPool:
    def __init__(
        self,
        concurrency: Optional[int] = None,
        poll_interval: Optional[float] = None,
    ) -> None:
        self.concurrency = max(1, int(concurrency if concurrency is not None else config.WORKER_CONCURRENCY))
        self._poll_interval = (
            float(poll_interval) if poll_interval is not None else config.WORKER_POLL_INTERVAL
        )
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._lock = threading.Lock()
        # worker 下标 -> 当前正在执行的 job_id（仅用于 /api/worker/status 观测）
        self._active: dict[int, int] = {}
        self.stats: dict[str, int] = {
            "claimed": 0,
            "applied": 0,
            "apply_rejected": 0,
            "error": 0,
            "fenced": 0,
        }

    def start(self) -> None:
        for idx in range(self.concurrency):
            t = threading.Thread(
                target=self._loop,
                args=(idx,),
                name=f"correction-worker-{idx + 1}",
                daemon=True,
            )
            t.start()
            self._threads.append(t)
        log.info("correction worker pool started: %d slot(s)", self.concurrency)

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=timeout)
        log.info("correction worker pool stopped")

    def status(self) -> dict[str, Any]:
        with self._lock:
            active_jobs = [
                {"worker": idx + 1, "job_id": job_id}
                for idx, job_id in sorted(self._active.items())
            ]
            alive = sum(1 for t in self._threads if t.is_alive())
            stats = dict(self.stats)
        return {
            "ok": True,
            "concurrency": self.concurrency,
            "workers_alive": alive,
            "slots_free": self.concurrency - len(active_jobs),
            "active_jobs": active_jobs,
            "poll_interval_seconds": self._poll_interval,
            "fault_hook_enabled": config.FAULT_HOOK_ENABLED,
            "stats": stats,
        }

    def _loop(self, worker_idx: int) -> None:
        while not self._stop.is_set():
            try:
                job = storage.claim_next_job()
            except Exception:
                log.exception("worker-%s claim failed", worker_idx + 1)
                self._stop.wait(0.2)
                continue
            if job is None:
                self._stop.wait(self._poll_interval)
                continue

            job_id = int(job["id"])
            with self._lock:
                self._active[worker_idx] = job_id
                self.stats["claimed"] += 1
            try:
                summary = storage.execute_correction_job(job) or {}
                outcome = summary.get("outcome", "unknown")
                key = {
                    "applied": "applied",
                    "rejected": "apply_rejected",
                    "error": "error",
                    "fenced": "fenced",
                }.get(outcome)
                if key is not None:
                    with self._lock:
                        self.stats[key] += 1
                log.info(
                    "worker-%s finished job %s -> %s",
                    worker_idx + 1, job_id, outcome,
                )
            except Exception:
                # execute_correction_job 已尽量兜底终态；这里再保一层，
                # 保证单个作业的意外不会杀死 worker 线程（名额持续可用）。
                log.exception("worker-%s job %s crashed outside executor", worker_idx + 1, job_id)
                with self._lock:
                    self.stats["error"] += 1
                self._stop.wait(0.1)
            finally:
                with self._lock:
                    self._active.pop(worker_idx, None)


# 兼容旧名称（README/旧脚本若引用 CorrectionWorker 仍可导入）。
CorrectionWorker = CorrectionWorkerPool
