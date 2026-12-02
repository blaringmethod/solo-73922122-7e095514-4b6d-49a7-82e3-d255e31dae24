"""运行配置（全部可用环境变量覆盖，便于 Docker Compose 与自测）。"""

from __future__ import annotations

import os
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent


def _bool(name: str, default: bool = False) -> bool:
    return os.environ.get(name, str(default)).strip().lower() in {"1", "true", "yes", "on"}


# SQLite 数据库文件路径（容器内挂载卷 /data/dome.db）
DB_PATH: str = os.environ.get("DOME_DB_PATH", str(_REPO_ROOT / "data" / "dome.db"))

# 允许 POST /api/admin/reset 清空全场数据（演示与自测用；生产可关闭）
ENABLE_RESET: bool = _bool("DOME_ENABLE_RESET", False)

# 首次启动且库为空时，载入「环形接缝 + 领单后更正被退回」演示场景
SEED_DEMO: bool = _bool("DOME_SEED_DEMO", False)

# 后台更正重算的人为延时（秒），仅用于验证「领单/完工不等待更正算完」。
# 更正请求也可用 recompute_delay_seconds 字段为单作业指定延时（覆盖本全局值），
# 便于在 /docs 与并行自测中精确制造「两单同时在算、落库先后不同」的时序。
RECOMPUTE_DELAY_SECONDS: float = float(os.environ.get("DOME_RECOMPUTE_DELAY_SECONDS", "0") or "0")

# 后台最多同时重算的作业数（全局名额）。现场要求固定为 2：
# 两个 worker 线程各自认领并执行一个作业；同一接缝的后续更正不会被提前认领，
# 因此一条接缝的积压不会占住另一条接缝的名额。
WORKER_CONCURRENCY: int = max(1, min(8, int(os.environ.get("DOME_WORKER_CONCURRENCY", "2") or "2")))

# 故障注入钩子（仅自测/演练）：允许更正载荷携带 inject_fault=true，
# worker 在重算阶段主动抛错，用于实测「失败作业释放名额、队列继续推进」。
# 生产/Compose 默认关闭，此时该字段被忽略，更正照常执行。
FAULT_HOOK_ENABLED: bool = _bool("DOME_FAULT_HOOK", False)

# worker 轮询待认领作业的间隔（秒）
WORKER_POLL_INTERVAL: float = float(os.environ.get("DOME_WORKER_POLL_INTERVAL", "0.05") or "0.05")

# 投影机录入上限
MAX_PROJECTORS: int = 32

# SQLite 写锁等待（毫秒）
BUSY_TIMEOUT_MS: int = 30_000

APP_NAME = "球幕调光发单服务"
APP_VERSION = "1.0.0"
