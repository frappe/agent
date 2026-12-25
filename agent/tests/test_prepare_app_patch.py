import tempfile
import unittest
from pathlib import Path

from agent.bench import Bench


class TestPrepareAppPatch(unittest.TestCase):
    def test_overwrites_existing_patch_with_same_filename(self):
        with tempfile.TemporaryDirectory() as directory:
            bench = Bench.__new__(Bench)
            bench.directory = directory
            app = "frappe"
            filename = "123.patch"
            patch_path = Path(directory) / "sites" / "patches" / app / filename
            patch_path.parent.mkdir(parents=True)
            patch_path.write_text("old patch content")

            bench.prepare_app_patch(app, "new patch content", filename)

            self.assertEqual(patch_path.read_text(), "new patch content")
