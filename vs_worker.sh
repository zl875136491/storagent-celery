#!/usr/bin/env bash
# 只消费 storagent-vs.<region>.v1。不会替换旧 worker.sh 的启动命令。
set -euo pipefail
: "${REGION:?REGION is required}"
: "${VS_CELERY_BROKER_URL:?VS_CELERY_BROKER_URL is required}"
worker_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
backend_root="${STORAGENT_BACKEND_ROOT:-${worker_dir}/backend/storagent}"
export PYTHONPATH="${worker_dir}:${backend_root}${PYTHONPATH:+:${PYTHONPATH}}"
export VS_REGION="${VS_REGION:-$REGION}"
export VS_QUEUE_PREFIX="${VS_QUEUE_PREFIX:-storagent-vs}"
export VS_PROTOCOL_VERSION="${VS_PROTOCOL_VERSION:-1}"
exec python -m src.virtual_storage.workers
