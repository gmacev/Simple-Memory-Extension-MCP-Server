"""Offline regression tests for the private runtime bootstrap."""

import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

PYTHON_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PYTHON_ROOT))
sys.path.insert(0, str(PYTHON_ROOT / "src"))
import bootstrap_runtime as bootstrap  # noqa: E402
from simple_memory_models import amd  # noqa: E402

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
            patch.object(bootstrap, "worker_sources", return_value=(self.project, "identity")),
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


class WorkerLaunchPathTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.env = Path(temp.name).resolve() / "environment"
        self.python = self.env / "Scripts/python.exe"
        self.python.parent.mkdir(parents=True)
        self.python.touch()
        (self.env / "pyvenv.cfg").touch()
        (self.env / "Lib/site-packages").mkdir(parents=True)

    @unittest.skipUnless(bootstrap.WINDOWS, "Windows directory junction")
    def test_junction_launches_same_environment_at_physical_path(self):
        import _winapi

        alias = self.env.with_name("redirected")
        _winapi.CreateJunction(str(self.env), str(alias))
        self.assertEqual(bootstrap.worker_launch_path(alias / "Scripts/python.exe"), self.python)

    def test_unrelated_environment_or_missing_file_keeps_original_path(self):
        other = self.env.with_name("other")
        (other / "Scripts").mkdir(parents=True)
        with (
            patch.object(bootstrap, "WINDOWS", True),
            patch.object(Path, "resolve", return_value=other),
        ):
            self.assertEqual(bootstrap.worker_launch_path(self.python), self.python)
            (other / "Scripts/python.exe").hardlink_to(self.python)
            (other / "pyvenv.cfg").touch()
            (other / "Lib/site-packages").mkdir(parents=True)
            self.assertEqual(bootstrap.worker_launch_path(self.python), self.python)
            (other / "pyvenv.cfg").unlink()
            (other / "pyvenv.cfg").hardlink_to(self.env / "pyvenv.cfg")
            self.assertEqual(bootstrap.worker_launch_path(self.python), self.python)

    def test_resolution_failure_is_optional(self):
        with (
            patch.object(bootstrap, "WINDOWS", True),
            patch.object(Path, "resolve", side_effect=OSError),
        ):
            self.assertEqual(bootstrap.worker_launch_path(self.python), self.python)

    def test_non_windows_never_resolves_venv_symlinks(self):
        with patch.object(bootstrap, "WINDOWS", False), patch.object(Path, "resolve") as resolve:
            self.assertEqual(bootstrap.worker_launch_path(self.python), self.python)
            resolve.assert_not_called()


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


class RadeonTests(unittest.TestCase):
    amd = (r"pci\ven_1002&dev_744c", "32.1")
    backend = bootstrap.radeon_backend([amd])

    def test_windows_auto_and_overrides(self):
        with (
            patch.dict(
                os.environ, {"SIMPLE_MEMORY_TORCH_BACKEND": "", "SIMPLE_MEMORY_DEVICE": "auto"}
            ),
            patch.object(bootstrap, "WINDOWS", True),
            patch.object(sys, "platform", "win32"),
            patch.object(sys, "getwindowsversion", create=True) as version,
            patch.object(bootstrap.platform, "machine", return_value="AMD64"),
            patch.object(subprocess, "run", side_effect=FileNotFoundError) as smi,
            patch.object(bootstrap, "windows_adapters", return_value=[self.amd]),
        ):
            version.return_value.build = 22631
            self.assertEqual(bootstrap.torch_backend(), self.backend)
            version.return_value.build = 19045
            self.assertEqual(bootstrap.torch_backend(), "auto")
            version.return_value.build = 22631
            os.environ["SIMPLE_MEMORY_DEVICE"] = "cpu"
            self.assertEqual(bootstrap.torch_backend(), "auto")
            os.environ["SIMPLE_MEMORY_DEVICE"] = "auto"
            smi.side_effect = None
            smi.return_value.stdout = "6.1"
            self.assertEqual(bootstrap.torch_backend(), "cu126")
            smi.return_value.stdout = "8.9"
            self.assertEqual(bootstrap.torch_backend(), "auto")
            os.environ["SIMPLE_MEMORY_TORCH_BACKEND"] = "cpu"
            self.assertEqual(bootstrap.torch_backend(), "cpu")

    def test_windows_vendor_only_and_driver_change(self):
        self.assertTrue(self.backend.startswith("windows-rocm"))
        self.assertEqual(bootstrap.radeon_backend([self.amd, self.amd]), self.backend)
        self.assertNotEqual(bootstrap.radeon_backend([(self.amd[0], "32.2")]), self.backend)
        future = (r"pci\ven_1002&dev_ffff", "99")
        self.assertIsNotNone(bootstrap.radeon_backend([future]))
        self.assertNotEqual(bootstrap.radeon_backend([future, self.amd]), self.backend)
        self.assertIsNone(bootstrap.radeon_backend([self.amd, (r"pci\ven_10de", "1")]))
        self.assertIsNone(bootstrap.radeon_backend([]))

    def test_hip_info_is_dynamic(self):
        with patch.object(subprocess, "run") as query:
            query.return_value.stdout = b"gfx1502:xnack- gfx90a gfx1502 GFX1201"
            python = Path("env/Scripts/python.exe")
            self.assertEqual(
                bootstrap.windows_gfx_targets(python), ["gfx1201", "gfx1502", "gfx90a"]
            )
            query.side_effect = FileNotFoundError
            self.assertEqual(bootstrap.windows_gfx_targets(python), [])

    def test_install_and_compute_before_ready(self):
        packages = bootstrap.tomllib.loads(LOCK)["package"]
        with (
            patch.object(bootstrap, "run") as run,
            patch.object(bootstrap, "windows_gfx_targets", return_value=["gfx1100"]),
        ):
            bootstrap.install_torch("uv", "python", self.backend, packages, ["sync"], {})
        core, install, probe = run.call_args_list
        self.assertIn("rocm-sdk-core==10.0.0", core.args[0])
        self.assertIn("torch[device-gfx1100]==2.13.0+rocm10.0.0", install.args[0])
        self.assertEqual(probe.args[0][-2], Path(amd.__file__))
        self.assertEqual(probe.args[0][-1], "gfx1100")
        self.assertEqual(probe.kwargs["timeout"], 90)

    def test_linux_kfd_detection(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(os, "access") as access:
            nodes = Path(temp)
            for i, value in enumerate(["0", "90010", "110001", "120001", "invalid", "150002"]):
                node = nodes / str(i)
                node.mkdir()
                (node / "properties").write_text(f"gfx_target_version {value}\n", encoding="ascii")
            access.return_value = False
            self.assertIsNone(bootstrap.linux_radeon_backend(nodes))
            access.return_value = True
            backend = bootstrap.linux_radeon_backend(nodes)
            self.assertEqual(backend.split(":")[1], "gfx1101,gfx1201,gfx1502,gfx90a")

    def test_linux_recovery_uses_cpu_wheel(self):
        packages = bootstrap.tomllib.loads(LOCK)["package"]
        with patch.object(
            bootstrap,
            "run",
            side_effect=[None, subprocess.CalledProcessError(1, "probe"), None, None],
        ) as run:
            bootstrap.install_torch(
                "uv", "python", "linux-rocm7.2:gfx1100:6.8", packages, ["sync"], {}
            )
        install, probe, clean, fallback = run.call_args_list
        self.assertIn("rocm7.2", install.args[0])
        self.assertEqual(probe.args[0][-1], "gfx1100")
        self.assertIn("--no-install-package", clean.args[0])
        self.assertIn("cpu", fallback.args[0])
        self.assertIn("--reinstall-package", fallback.args[0])

    def test_mixed_gpu_matches_verified_architecture(self):
        devices = [
            SimpleNamespace(gcnArchName="gfx1151", total_memory=32000, is_integrated=True),
            SimpleNamespace(gcnArchName="gfx1100:xnack-", total_memory=16000),
        ]
        cuda = SimpleNamespace(
            device_count=lambda: len(devices), get_device_properties=devices.__getitem__
        )
        self.assertEqual(amd.select_device(cuda, {"gfx1151", "gfx1100"}), (1, "gfx1100"))
        self.assertEqual(amd.select_device(cuda, {"gfx1151"}), (0, "gfx1151"))
        self.assertIsNone(amd.select_device(cuda, {"gfx1201"}))

    def test_failed_install_or_probe_restores_cpu_and_cancellation_propagates(self):
        for error in (subprocess.CalledProcessError(1, "uv"), subprocess.TimeoutExpired("gpu", 90)):
            with (
                patch.object(bootstrap, "install_radeon", side_effect=error),
                patch.object(bootstrap, "run") as run,
            ):
                bootstrap.install_torch("uv", "python", self.backend, [], ["sync"], {})
                run.assert_called_once_with(["sync", "--reinstall-package", "torch"], env={})
        with (
            patch.object(bootstrap, "install_radeon", side_effect=InterruptedError),
            self.assertRaises(InterruptedError),
        ):
            bootstrap.install_torch("uv", "python", self.backend, [], ["sync"], {})


class WorkerSnapshotTests(unittest.TestCase):
    def test_only_release_metadata_is_ignored_for_warmup(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def publish(version, suffix, extra=b""):
                project = root / f"snapshot-{os.getpid()}-{suffix}"
                package = project / "src" / "simple_memory_models"
                package.mkdir(parents=True)
                data = f'__version__ = "{version}"\n'.encode() + extra
                (package / "__init__.py").write_bytes(data)
                with patch.object(bootstrap, "PROJECT", project):
                    target, identity = bootstrap.worker_sources(root, os.getpid())
                installed = target / "simple_memory_models" / "__init__.py"
                self.assertEqual(installed.read_bytes(), data)
                return target, identity

            previous, identity = publish("6.1.1", "abcde1")
            self.assertEqual(identity, str(previous))
            current, updated = publish("6.1.2", "abcde2")
            self.assertNotEqual(current, previous)
            self.assertEqual(identity, updated)
            _, changed = publish("6.1.3", "abcde3", b"feature = True\n")
            self.assertNotEqual(identity, changed)

    def test_publishes_new_and_changed_workers_through_runtime_alias(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "runtime"
            root.mkdir()
            alias = Path(directory) / "alias"
            if os.name == "nt":
                subprocess.run(
                    ["cmd.exe", "/d", "/c", "mklink", "/J", "alias", "runtime"],
                    cwd=directory,
                    check=True,
                    capture_output=True,
                )
            else:
                alias.symlink_to(root, target_is_directory=True)
            pid = os.getpid()
            targets = []
            for version in (1, 2):
                project = alias / f"snapshot-{pid}-abcde{version}"
                (project / "src").mkdir(parents=True)
                project = project.resolve()
                self.assertNotEqual(project.parent, alias)
                self.assertTrue(project.parent.samefile(alias))
                content = f"value = {version}\n"
                (project / "src" / "worker.py").write_text(content)
                with patch.object(bootstrap, "PROJECT", project):
                    target, identity = bootstrap.worker_sources(alias, pid)
                self.assertEqual(str(target), identity)
                self.assertFalse((project / "src").exists())
                self.assertTrue((target / ".ready").is_file())
                self.assertEqual((target / "worker.py").read_text(), content)
                targets.append(target)
            self.assertNotEqual(*targets)

    def test_rejects_snapshot_outside_runtime(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "runtime"
            root.mkdir()
            project = Path(directory) / f"snapshot-{os.getpid()}-abcdef"
            (project / "src").mkdir(parents=True)
            worker = project / "src" / "worker.py"
            worker.write_text("value = 1\n")
            with patch.object(bootstrap, "PROJECT", project), self.assertRaises(ValueError):
                bootstrap.worker_sources(root, os.getpid())
            self.assertEqual(worker.read_text(), "value = 1\n")
            self.assertFalse((project / "src" / ".ready").exists())

    def test_identity_check_error_leaves_snapshot_untouched(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            project = root / f"snapshot-{os.getpid()}-abcdef"
            (project / "src").mkdir(parents=True)
            with (
                patch.object(bootstrap, "PROJECT", project),
                patch.object(Path, "samefile", side_effect=PermissionError),
                self.assertRaises(PermissionError),
            ):
                bootstrap.worker_sources(root, os.getpid())
            self.assertTrue((project / "src").is_dir())
            self.assertFalse((project / "src" / ".ready").exists())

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
                target, _ = bootstrap.worker_sources(root, os.getpid())
            self.assertFalse((first / "src").exists())
            self.assertEqual("value = 1\n", (target / "pkg" / "worker.py").read_text())
            self.assertTrue((target / ".ready").is_file())
            with patch.object(bootstrap, "PROJECT", second):
                reused, _ = bootstrap.worker_sources(root, os.getpid())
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
