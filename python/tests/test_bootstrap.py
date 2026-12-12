"""Offline regression tests for the private runtime bootstrap."""

import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

PYTHON_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PYTHON_ROOT))
import bootstrap_runtime as bootstrap  # noqa: E402

LOCK = (PYTHON_ROOT / "uv.lock").read_text(encoding="utf-8")


def project_version(lock, version):
    return re.sub(
        r'(name = "simple-memory-models"\nversion = ")[^"]+',
        lambda match: match.group(1) + version,
        lock,
        count=1,
    )


class EnvironmentKeyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.project = Path(self.temp.name)
        self.optimizer = self.project / "optimize_imports.py"
        self.optimizer.write_text("first", encoding="utf-8")
        self.project_patch = patch.object(bootstrap, "PROJECT", self.project)
        self.project_patch.start()
        self.addCleanup(self.project_patch.stop)

    def test_project_release_does_not_invalidate_dependencies(self):
        self.assertNotEqual(LOCK, project_version(LOCK, "999.999.999"))
        self.assertEqual(
            bootstrap.environment_key(LOCK, "cpu"),
            bootstrap.environment_key(project_version(LOCK, "999.999.999"), "cpu"),
        )

    def test_dependency_backend_and_optimizer_changes_invalidate(self):
        original = bootstrap.environment_key(LOCK, "cpu")
        dependency_change = re.sub(
            r'(name = "torch"\nversion = ")[^"]+', r"\g<1>999.999.999", LOCK, count=1
        )
        self.assertNotEqual(LOCK, dependency_change)
        self.assertNotEqual(original, bootstrap.environment_key(dependency_change, "cpu"))
        self.assertNotEqual(original, bootstrap.environment_key(LOCK, "cu126"))
        self.optimizer.write_text("changed optimizer", encoding="utf-8")
        self.assertNotEqual(original, bootstrap.environment_key(LOCK, "cpu"))

    def test_failed_install_is_retried_and_successful_release_update_reuses_cache(self):
        root = self.project / "cache"
        lockfile = self.project / "uv.lock"
        lockfile.write_text(LOCK, encoding="utf-8")
        calls = []

        def fake_run(args, **kwargs):
            calls.append(args)
            if len(calls) == 1:
                raise subprocess.CalledProcessError(1, args)
            key = bootstrap.environment_key(lockfile.read_text(encoding="utf-8"), "platform")
            python = root / "environments" / key / ("Scripts" if bootstrap.WINDOWS else "bin")
            python.mkdir(parents=True, exist_ok=True)
            (python / f"python{bootstrap.EXE}").touch()

        with (
            patch.object(bootstrap, "torch_backend", return_value="platform"),
            patch.object(bootstrap, "run", side_effect=fake_run),
            patch.object(bootstrap, "worker_sources", return_value=self.project),
            patch.object(bootstrap, "prune_unused"),
            patch.dict(os.environ, {"SIMPLE_MEMORY_UV": "uv"}),
        ):
            with self.assertRaises(subprocess.CalledProcessError):
                bootstrap.provision(root, os.getpid())
            self.assertFalse(list((root / "environments").glob("*.ready")))
            first = bootstrap.provision(root, os.getpid())
            installed_calls = len(calls)
            lockfile.write_text(project_version(LOCK, "999.999.999"), encoding="utf-8")
            second = bootstrap.provision(root, os.getpid())
            self.assertEqual(first, second)
            self.assertEqual(installed_calls, len(calls))


class TorchSelectionTests(unittest.TestCase):
    def test_platform_pins_are_forwarded_to_uv(self):
        packages = [
            {
                "name": "simple-memory-models",
                "dependencies": [
                    {"name": "numpy", "version": "2"},
                    {"name": "torch", "version": "2.2.2", "marker": "sys_platform == 'darwin'"},
                    {"name": "torch", "version": "2.13.0", "marker": "sys_platform != 'darwin'"},
                ],
            }
        ]
        self.assertEqual(
            bootstrap.torch_requirements(packages),
            [
                "torch==2.2.2; sys_platform == 'darwin'",
                "torch==2.13.0; sys_platform != 'darwin'",
            ],
        )

    def test_missing_pin_cannot_install_unconstrained_torch(self):
        packages = [{"name": "simple-memory-models", "dependencies": []}]
        with self.assertRaises(ValueError):
            bootstrap.torch_requirements(packages)


class WorkerSnapshotTests(unittest.TestCase):
    def test_only_expired_snapshots_of_dead_owners_are_removed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            dead = root / "snapshot-123-abcdef"
            live = root / "snapshot-456-abcdef"
            recent = root / "snapshot-123-ghijkl"
            unrelated = root / "snapshot-not-managed"
            for item in (dead, live, recent, unrelated):
                item.mkdir()
                if item != recent:
                    os.utime(item, (1, 1))
            with patch.object(bootstrap, "process_alive", side_effect=lambda pid: pid == 456):
                bootstrap.prune_snapshots(root)
            self.assertEqual(set(root.iterdir()), {live, recent, unrelated})

    def test_moves_snapshot_and_reuses_identical_content(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = root / "snapshot-first"
            second = root / "snapshot-second"
            for snapshot in (first, second):
                (snapshot / "src" / "pkg").mkdir(parents=True)
                (snapshot / "src" / "pkg" / "worker.py").write_text("value = 1\n")

            with patch.object(bootstrap, "PROJECT", first):
                target = bootstrap.worker_sources(root, os.getpid())
            self.assertFalse((first / "src").exists())
            self.assertEqual("value = 1\n", (target / "pkg" / "worker.py").read_text())
            self.assertTrue((target / ".ready").is_file())
            with patch.object(bootstrap, "PROJECT", second):
                reused = bootstrap.worker_sources(root, os.getpid())
            self.assertEqual(target, reused)
            self.assertTrue((second / "src" / "pkg" / "worker.py").is_file())

    def test_refuses_to_move_non_snapshot_source(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            project = root / "original"
            (project / "src").mkdir(parents=True)
            (project / "src" / "worker.py").write_text("value = 1\n")
            with patch.object(bootstrap, "PROJECT", project), self.assertRaises(ValueError):
                bootstrap.worker_sources(root, os.getpid())
            self.assertTrue((project / "src" / "worker.py").is_file())


class LockTests(unittest.TestCase):
    def test_locked_runtime_is_skipped_then_can_be_acquired(self):
        with tempfile.TemporaryDirectory() as directory:
            lockfile = Path(directory) / "runtime.lock"
            source = """
import sys
from pathlib import Path
from bootstrap_runtime import locked

with locked(Path(sys.argv[1])):
    print("ready", flush=True)
    sys.stdin.readline()
"""
            child = subprocess.Popen(
                [sys.executable, "-B", "-c", source, str(lockfile)],
                cwd=PYTHON_ROOT,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
            )
            try:
                self.assertEqual("ready\n", child.stdout.readline())
                with bootstrap.locked(lockfile, wait=False) as acquired:
                    self.assertFalse(acquired)
            finally:
                child.communicate(input="release\n", timeout=10)
            self.assertEqual(0, child.returncode)
            with bootstrap.locked(lockfile, wait=False) as acquired:
                self.assertTrue(acquired)


if __name__ == "__main__":
    unittest.main()
