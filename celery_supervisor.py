"""Supervise the heavy and fast Celery worker processes inside one container."""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

_worker_dir = Path(__file__).resolve().parent
_backend_root = Path(os.getenv("STORAGENT_BACKEND_ROOT", str(_worker_dir / "backend" / "storagent")))
if str(_worker_dir) not in sys.path:
  sys.path.insert(0, str(_worker_dir))
if str(_backend_root) not in sys.path:
  sys.path.insert(0, str(_backend_root))

from src.core.celery_routing import (  # noqa: E402
  fast_task_queue_name,
  normalize_protocol_version,
  normalize_queue_prefix,
  normalize_region,
  task_queue_name,
)


@dataclass(frozen=True)
class WorkerSpec:
  """Launch definition for one supervised Celery worker subprocess."""

  role: str
  queue: str
  hostname: str
  concurrency: int
  beat_enabled: bool
  argv: tuple[str, ...]
  env: dict[str, str]


def _as_bool(raw: str | None, default: bool) -> bool:
  value = str(raw or "").strip().lower()
  if not value:
    return default
  return value in {"1", "true", "yes", "on"}


def _positive_int(raw: str | None, default: int) -> int:
  try:
    return max(int(str(raw or "").strip()), 1)
  except ValueError:
    return default


def _fast_worker_name(heavy_name: str, configured_fast: str | None) -> str:
  explicit = str(configured_fast or "").strip()
  if explicit:
    return explicit
  if "@" in heavy_name:
    node, host = heavy_name.split("@", 1)
    return f"{node}-fast@{host}"
  return f"{heavy_name}-fast"


def build_worker_specs(environ: Mapping[str, str]) -> list[WorkerSpec]:
  """Build heavy (optional Beat) and fast worker process specs from env."""
  region = normalize_region(environ.get("REGION", ""))
  protocol = normalize_protocol_version(environ.get("CELERY_TASK_PROTOCOL_VERSION", "2"))
  prefix = normalize_queue_prefix(environ.get("CELERY_TASK_QUEUE_PREFIX", "storagent"))
  log_level = str(environ.get("CELERY_LOG_LEVEL", "INFO") or "INFO").strip() or "INFO"

  heavy_queue = task_queue_name(region, queue_prefix=prefix, protocol_version=protocol)
  fast_queue = fast_task_queue_name(region, queue_prefix=prefix, protocol_version=protocol)

  heavy_hostname = str(environ.get("CELERY_WORKER_NAME", "") or "").strip() or f"storagent-{region}@%h"
  fast_hostname = _fast_worker_name(heavy_hostname, environ.get("CELERY_FAST_WORKER_NAME"))
  heavy_concurrency = _positive_int(environ.get("CELERY_WORKER_CONCURRENCY"), 2)
  fast_concurrency = _positive_int(environ.get("CELERY_FAST_WORKER_CONCURRENCY"), 2)
  beat_enabled = _as_bool(environ.get("CELERY_BEAT_ENABLED"), True)

  base_env = dict(environ)
  heavy_argv = [
    sys.executable,
    "-m",
    "celery",
    "-A",
    "celery_app:app",
    "worker",
    "--events",
    f"--queues={heavy_queue}",
    f"--hostname={heavy_hostname}",
    f"--loglevel={log_level}",
    f"--concurrency={heavy_concurrency}",
  ]
  if beat_enabled:
    heavy_argv.extend(["--beat", "--scheduler=scheduler:RegionMongoBeatScheduler"])

  fast_argv = [
    sys.executable,
    "-m",
    "celery",
    "-A",
    "celery_app:app",
    "worker",
    "--events",
    f"--queues={fast_queue}",
    f"--hostname={fast_hostname}",
    f"--loglevel={log_level}",
    f"--concurrency={fast_concurrency}",
  ]

  return [
    WorkerSpec(
      role="heavy",
      queue=heavy_queue,
      hostname=heavy_hostname,
      concurrency=heavy_concurrency,
      beat_enabled=beat_enabled,
      argv=tuple(heavy_argv),
      env={
        **base_env,
        "CELERY_WORKER_ROLE": "heavy",
        "CELERY_TASK_QUEUE": heavy_queue,
        "CELERY_WORKER_NAME": heavy_hostname,
        "CELERY_WORKER_CONCURRENCY": str(heavy_concurrency),
        "CELERY_BEAT_ENABLED": "true" if beat_enabled else "false",
      },
    ),
    WorkerSpec(
      role="fast",
      queue=fast_queue,
      hostname=fast_hostname,
      concurrency=fast_concurrency,
      beat_enabled=False,
      argv=tuple(fast_argv),
      env={
        **base_env,
        "CELERY_WORKER_ROLE": "fast",
        "CELERY_TASK_QUEUE": fast_queue,
        "CELERY_WORKER_NAME": fast_hostname,
        "CELERY_WORKER_CONCURRENCY": str(fast_concurrency),
        "CELERY_BEAT_ENABLED": "false",
      },
    ),
  ]


def _terminate_children(children: list[tuple[WorkerSpec, subprocess.Popen[bytes]]], sig: int, grace: float) -> None:
  for _spec, proc in children:
    if proc.poll() is None:
      try:
        proc.send_signal(sig)
      except ProcessLookupError:
        pass
  deadline = time.monotonic() + grace
  for _spec, proc in children:
    remaining = max(deadline - time.monotonic(), 0.0)
    if proc.poll() is None:
      try:
        proc.wait(timeout=remaining)
      except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=2.0)


def main() -> int:
  specs = build_worker_specs(os.environ)
  grace_seconds = float(os.getenv("CELERY_SUPERVISOR_STOP_GRACE_SECONDS", "20.0") or "20.0")
  children: list[tuple[WorkerSpec, subprocess.Popen[bytes]]] = []
  stop_signal: int | None = None

  def _handle_signal(signum: int, _frame: object) -> None:
    nonlocal stop_signal
    stop_signal = signum

  for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
    signal.signal(sig, _handle_signal)

  try:
    for spec in specs:
      print(
        f"[celery-supervisor] starting role={spec.role} queue={spec.queue} "
        f"hostname={spec.hostname} concurrency={spec.concurrency} beat={spec.beat_enabled}",
        flush=True,
      )
      proc = subprocess.Popen(spec.argv, env=spec.env, cwd=str(_worker_dir))
      children.append((spec, proc))

    while stop_signal is None:
      for spec, proc in children:
        rc = proc.poll()
        if rc is not None:
          print(
            f"[celery-supervisor] worker exited unexpectedly role={spec.role} rc={rc}; stopping peers",
            file=sys.stderr,
            flush=True,
          )
          _terminate_children(children, signal.SIGTERM, grace_seconds)
          return rc if rc != 0 else 1
      time.sleep(0.25)

    print(f"[celery-supervisor] received signal {stop_signal}; stopping workers", flush=True)
    _terminate_children(children, stop_signal, grace_seconds)
    return 0
  finally:
    for _spec, proc in children:
      if proc.poll() is None:
        proc.kill()


if __name__ == "__main__":
  raise SystemExit(main())
