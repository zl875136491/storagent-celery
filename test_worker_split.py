"""Unit checks for storagent-celery heavy/fast worker split and Beat routing."""
from __future__ import annotations

import importlib
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

_WORKER_DIR = Path(__file__).resolve().parent
_BACKEND_ROOT = _WORKER_DIR.parent / "storagent"
for _path in (str(_WORKER_DIR), str(_BACKEND_ROOT)):
  if _path not in sys.path:
    sys.path.insert(0, _path)

import celery_supervisor  # noqa: E402


class WorkerSplitTest(unittest.TestCase):
  def _reload_celery_app(self, **env_overrides: str):
    env = {
      "REGION": "beijing",
      "CELERY_BROKER_URL": "mongodb://localhost:27017/storagent_celery",
      "SYNC_AUTHORITY_REGION": "beijing",
      "VS_HOME_REGION": "beijing",
      "VS_ENABLED": "true",
      "AUTO_HEAL_ENABLED": "true",
      **env_overrides,
    }
    with mock.patch.dict(os.environ, env, clear=False):
      sys.modules.pop("celery_app", None)
      return importlib.import_module("celery_app")

  def test_heavy_role_keeps_beat_and_routes_fast_entries_to_fast_queue(self) -> None:
    mod = self._reload_celery_app(CELERY_WORKER_ROLE="heavy")
    self.assertEqual(mod.heavy_queue, "storagent.beijing.v2")
    self.assertEqual(mod.fast_queue, "storagent.beijing.fast.v2")
    self.assertEqual(mod.worker_queue, "storagent.beijing.v2")
    self.assertEqual([q.name for q in mod.app.conf.task_queues], ["storagent.beijing.v2"])

    beat = mod.app.conf.beat_schedule
    self.assertEqual(beat["storagent.virtual-storage-scan"]["options"]["queue"], "storagent.beijing.fast.v2")
    self.assertEqual(beat["storagent.recover-queued-maintenance"]["options"]["queue"], "storagent.beijing.fast.v2")
    self.assertEqual(beat["storagent.cluster-health"]["options"]["queue"], "storagent.beijing.fast.v2")
    self.assertEqual(beat["storagent.replication-convergence-probe"]["options"]["queue"], "storagent.beijing.fast.v2")
    self.assertEqual(beat["storagent.cleanup-expired-tokens"]["options"]["queue"], "storagent.beijing.fast.v2")
    self.assertEqual(beat["storagent.file-inventory-sync"]["options"]["queue"], "storagent.beijing.v2")
    self.assertEqual(beat["storagent.etcd-reconcile"]["options"]["queue"], "storagent.beijing.v2")
    self.assertGreaterEqual(beat["storagent.recover-queued-maintenance"]["options"]["expires"], 60.0)
    self.assertGreaterEqual(beat["storagent.replication-reconcile"]["options"]["expires"], 300.0)

  def test_fast_role_binds_only_fast_queue_without_beat_schedule(self) -> None:
    mod = self._reload_celery_app(CELERY_WORKER_ROLE="fast")
    self.assertEqual(mod.worker_queue, "storagent.beijing.fast.v2")
    self.assertEqual([q.name for q in mod.app.conf.task_queues], ["storagent.beijing.fast.v2"])
    self.assertEqual(mod.app.conf.beat_schedule, {})

  def test_all_role_declares_both_queues_for_smoke_compat(self) -> None:
    mod = self._reload_celery_app(CELERY_WORKER_ROLE="all")
    self.assertEqual(
      [q.name for q in mod.app.conf.task_queues],
      ["storagent.beijing.v2", "storagent.beijing.fast.v2"],
    )

  def test_supervisor_builds_heavy_with_beat_and_fast_without_beat(self) -> None:
    specs = celery_supervisor.build_worker_specs({
      "REGION": "beijing",
      "CELERY_WORKER_CONCURRENCY": "2",
      "CELERY_FAST_WORKER_CONCURRENCY": "3",
      "CELERY_BEAT_ENABLED": "true",
    })
    self.assertEqual([s.role for s in specs], ["heavy", "fast"])
    heavy, fast = specs
    self.assertEqual(heavy.queue, "storagent.beijing.v2")
    self.assertEqual(heavy.hostname, "storagent-beijing@%h")
    self.assertTrue(heavy.beat_enabled)
    self.assertIn("--beat", heavy.argv)
    self.assertIn("--queues=storagent.beijing.v2", heavy.argv)
    self.assertEqual(heavy.env["CELERY_WORKER_ROLE"], "heavy")

    self.assertEqual(fast.queue, "storagent.beijing.fast.v2")
    self.assertEqual(fast.hostname, "storagent-beijing-fast@%h")
    self.assertEqual(fast.concurrency, 3)
    self.assertFalse(fast.beat_enabled)
    self.assertNotIn("--beat", fast.argv)
    self.assertIn("--queues=storagent.beijing.fast.v2", fast.argv)
    self.assertEqual(fast.env["CELERY_WORKER_ROLE"], "fast")
    self.assertEqual(fast.env["CELERY_BEAT_ENABLED"], "false")

  def test_external_vs_bridge_disables_embedded_vs_scan_schedule(self) -> None:
    mod = self._reload_celery_app(
      CELERY_WORKER_ROLE="heavy",
      VS_INTERNAL_BASE_URL="https://10.32.12.110:8443",
    )
    self.assertNotIn("storagent.virtual-storage-scan", mod.app.conf.beat_schedule)


if __name__ == "__main__":
  unittest.main()
