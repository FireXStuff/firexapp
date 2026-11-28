import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile


class UiResourceTests(unittest.TestCase):
    def _run_python(self, script, *args):
        # Import in a fresh process so package discovery and atexit cleanup are
        # tested without replacing another test's cached web_app module.
        result = subprocess.run(
            [sys.executable, "-c", script, *map(str, args)],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_filesystem_ui_resources_can_be_imported(self):
        # files() returns a Path here, not a context manager on Python 3.14.
        self._run_python("""
from pathlib import Path
from firex_flame.web_app import UI_RESOURCE_DIR

assert (Path(UI_RESOURCE_DIR) / "index.html").is_file()
""")

    def test_zipped_ui_resources_live_until_resource_manager_closes(self):
        with tempfile.TemporaryDirectory() as tmp:
            archive = Path(tmp) / "ui.zip"
            with ZipFile(archive, "w") as ui:
                ui.writestr("firex_flame_ui/__init__.py", "")
                ui.writestr("firex_flame_ui/index.html", "test UI")

            self._run_python(
                """
import sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])
from firex_flame.web_app import UI_RESOURCE_DIR, file_manager

root = Path(UI_RESOURCE_DIR)
assert (root / "index.html").read_text() == "test UI"
file_manager.close()
assert not root.exists(), "Extracted resources must be removed on cleanup"
""",
                archive,
            )
