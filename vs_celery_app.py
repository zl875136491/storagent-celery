"""独立虚拟存储 worker 入口。

队列前缀和 broker 账号都由 VS_* 环境给出，不订阅 storagent.<region>.v2。
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

backend_root = Path(os.getenv("STORAGENT_BACKEND_ROOT", "/app/backend/storagent"))
if str(backend_root) not in sys.path:
  sys.path.insert(0, str(backend_root))

from src.virtual_storage.workers.celery_app import celery_app as app  # noqa: E402

__all__ = ["app"]
