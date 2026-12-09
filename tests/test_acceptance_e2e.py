import json
import tempfile
import unittest
from pathlib import Path

from model_patch_loader.acceptance import AcceptanceConfig, run_acceptance


class AcceptanceEndToEndTest(unittest.TestCase):
    def test_tiny_real_process_acceptance_is_green(self):
        with tempfile.TemporaryDirectory(prefix="model-patch-e2e-") as temporary:
            root = Path(temporary)
            config = AcceptanceConfig(
                workdir=root / "work",
                report_path=root / "report.json",
                profile="tiny",
                nodes=2,
                shard_count=4,
                shard_mib=1,
                patch_shards=2,
                race_iterations=1,
                clean_workdir=True,
                enforce_resource_gates=False,
                process_timeout_s=45,
            )
            report = run_acceptance(config)
            self.assertTrue(
                report["ok"],
                json.dumps(report.get("checks", []), ensure_ascii=False, indent=2),
            )
            self.assertEqual(report["violations"]["mixed"], 0)
            self.assertEqual(report["violations"]["invalid"], 0)
            self.assertEqual(report["violations"]["mmap_leak_after_release"], 0)
            self.assertTrue((root / "report.json").exists())


if __name__ == "__main__":
    unittest.main()
