"""Provision the npm package's private Python runtime without pip or a shell."""

import errno
import gzip
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import threading
import time
import tomllib
from contextlib import contextmanager
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
WINDOWS = sys.platform == "win32"
EXE = ".exe" if WINDOWS else ""
CANCELLED = threading.Event()
# Bump only when the environment construction or layout becomes incompatible.
ENVIRONMENT_SCHEMA_VERSION = 1
RUNTIME_RETENTION_SECONDS = 14 * 24 * 60 * 60


def check_cancelled():
    if CANCELLED.is_set():
        raise InterruptedError("The MCP process stopped during Python setup")


def watch_parent():
    os.read(sys.stdin.fileno(), 1)
    CANCELLED.set()


@contextmanager
def locked(file, *, wait=True):
    # Hold the OS lock across child commands. A terminated process releases it.
    file.parent.mkdir(parents=True, exist_ok=True)
    with file.open("a+b") as handle:
        if WINDOWS:
            import msvcrt

            def acquire():
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            def acquire():
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)

        while True:
            check_cancelled()
            try:
                acquire()
                break
            except OSError as error:
                if error.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                    raise
                if not wait:
                    yield False
                    return
                CANCELLED.wait(0.5)
        yield True


def report(message):
    print(message, file=sys.stderr, flush=True)


def run(args, *, env=None, timeout=None):
    check_cancelled()
    start = time.monotonic()
    with subprocess.Popen(args, env=env, stdin=subprocess.DEVNULL, stdout=sys.stderr) as child:
        while child.poll() is None:
            if CANCELLED.wait(0.2) or (timeout and time.monotonic() - start > timeout):
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                check_cancelled()
                raise subprocess.TimeoutExpired(args, timeout)
        if child.returncode:
            raise subprocess.CalledProcessError(child.returncode, args)


def windows_adapters():
    """Read the current video map, ignoring stale display driver installations."""
    import winreg

    with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DEVICEMAP\VIDEO") as video:
        for index in range(winreg.QueryInfoKey(video)[1]):
            _, path, _ = winreg.EnumValue(video, index)
            prefix = "\\registry\\machine\\"
            if not isinstance(path, str) or not path.lower().startswith(prefix):
                continue
            try:
                with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, path[len(prefix) :]) as key:
                    yield tuple(
                        str(winreg.QueryValueEx(key, field)[0]).lower()
                        for field in ("MatchingDeviceId", "DriverVersion")
                    )
            except OSError:
                continue


def radeon_backend(adapters):
    # Use PCI vendor IDs only. Marketing names vary across drivers and locales.
    devices = set()
    for hardware, driver in adapters:
        if hardware.startswith(r"pci\ven_10de"):
            return None
        if hardware.startswith(r"pci\ven_1002"):
            devices.add((hardware, driver))
    if devices:
        return "windows-rocm10.0.0:" + digest(json.dumps(sorted(devices)).encode())
    return None


def windows_gfx_targets(python):
    # The pinned AMD core wheel ships this tool. Never search PATH for it.
    tool = Path(python).parents[1] / "Lib/site-packages/_rocm_sdk_core/bin/hipInfo.exe"
    try:
        info = subprocess.run(
            [tool], capture_output=True, timeout=30, check=True, stdin=subprocess.DEVNULL
        )
    except (OSError, subprocess.SubprocessError):
        return []
    return sorted(
        set(re.findall(r"\bgfx[0-9][0-9a-f]*\b", info.stdout.decode(errors="replace").lower()))
    )


def linux_radeon_backend(nodes=Path("/sys/class/kfd/kfd/topology/nodes")):
    # KFD exports major * 10000 + minor * 100 + stepping, even without ROCm tools.
    if not os.access("/dev/kfd", os.R_OK | os.W_OK):
        return None
    found = set()
    for path in nodes.glob("*/properties"):
        try:
            data = path.read_text(encoding="ascii")
        except OSError:
            continue
        match = re.search(r"^gfx_target_version\s+(\d{1,6})$", data, re.MULTILINE)
        if match:
            major, rest = divmod(int(match[1]), 10000)
            minor, step = divmod(rest, 100)
            target = f"gfx{major}{minor}{step:x}"
            if major and minor < 10 and step < 16:
                found.add(target)
    if found:
        return f"linux-rocm7.2:{','.join(sorted(found))}:{platform.release()}"
    return None


def torch_backend():
    if sys.platform == "darwin":
        return "platform"
    override = os.environ.get("SIMPLE_MEMORY_TORCH_BACKEND", "").strip()
    if override and override != "auto":
        return override
    if os.getenv("UV_CUDA_DRIVER_VERSION") or os.getenv("UV_AMD_GPU_ARCHITECTURE"):
        return "auto"
    try:
        result = subprocess.run(
            ["nvidia-smi", "--query-gpu=compute_cap", "--format=csv,noheader"],
            capture_output=True,
            check=True,
            text=True,
            timeout=10,
        )
        if result.stdout.strip():
            return "cu126" if any(float(row) < 7.5 for row in result.stdout.split()) else "auto"
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    if os.getenv("SIMPLE_MEMORY_DEVICE", "auto").strip().lower() != "auto":
        return "auto"
    if WINDOWS and sys.getwindowsversion().build >= 22000 and platform.machine().lower() == "amd64":
        try:
            return radeon_backend(windows_adapters()) or "auto"
        except OSError:
            pass
    if sys.platform == "linux" and platform.machine() == "x86_64":
        return linux_radeon_backend() or "auto"
    return "auto"


def install_radeon(uv, python, backend, packages):
    if backend.startswith("linux-rocm7.2:"):
        install_backend(uv, python, "rocm7.2", packages)
        targets = backend.split(":")[1].split(",")
    else:
        if not any(req.split(";")[0] == "torch==2.13.0" for req in torch_requirements(packages)):
            raise ValueError("No matching Windows ROCm build for the locked PyTorch version")
        install = [
            uv,
            "pip",
            "install",
            "--no-config",
            "--python",
            python,
            "--index",
            "https://stable.repo.amd.com/rocm/whl-next/",
        ]
        run([*install, "--only-binary", "rocm-sdk-core", "rocm-sdk-core==10.0.0"])
        targets = windows_gfx_targets(python)
        extras = ",".join(f"device-{target}" for target in targets) or "device-all"
        report(f"Selecting AMD kernels ({extras})")
        run([*install, "--only-binary", "torch", f"torch[{extras}]==2.13.0+rocm10.0.0"])
    # Isolate driver crashes and hangs from the bootstrap process.
    probe = PROJECT / "src/simple_memory_models/amd.py"
    run([python, "-I", probe, ",".join(targets)], timeout=90)


def digest(*parts):
    return hashlib.sha256(b"\0".join(parts)).hexdigest()[:24]


def process_alive(pid):
    if WINDOWS:
        import ctypes
        from ctypes import wintypes

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
        kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
        handle = kernel.OpenProcess(0x100000, False, pid)  # SYNCHRONIZE
        if not handle:
            return ctypes.get_last_error() != 87  # Invalid process ID
        try:
            return kernel.WaitForSingleObject(handle, 0) != 0
        finally:
            kernel.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def register_use(directory, pid):
    leases = directory.with_suffix(".leases")
    leases.mkdir(exist_ok=True)
    for lease in leases.iterdir():
        if lease.name.isdecimal() and not process_alive(int(lease.name)):
            lease.unlink(missing_ok=True)
    (leases / str(pid)).touch()
    leases.touch()


def prune_unused(current):
    expired = time.time() - RUNTIME_RETENTION_SECONDS
    for candidate in current.parent.iterdir():
        if (
            candidate == current
            or not candidate.is_dir()
            or not re.fullmatch(r"[a-f0-9]{24}", candidate.name)
        ):
            continue
        with locked(candidate.with_suffix(".lock"), wait=False) as acquired:
            if not acquired or not candidate.is_dir():
                continue
            leases = candidate.with_suffix(".leases")
            last_use = leases.stat().st_mtime if leases.is_dir() else candidate.stat().st_mtime
            if last_use > expired or (
                leases.is_dir()
                and any(
                    lease.name.isdecimal() and process_alive(int(lease.name))
                    for lease in leases.iterdir()
                )
            ):
                continue
            candidate.with_suffix(".ready").unlink(missing_ok=True)
            (candidate / ".ready").unlink(missing_ok=True)
            shutil.rmtree(candidate)
            if leases.is_dir():
                shutil.rmtree(leases)


def prune_snapshots(root):
    expired = time.time() - RUNTIME_RETENTION_SECONDS
    for snapshot in root.glob("snapshot-*"):
        match = re.fullmatch(r"snapshot-([1-9][0-9]{0,8})-[a-zA-Z0-9]{6}", snapshot.name)
        if not match or snapshot.is_symlink() or not snapshot.is_dir():
            continue
        if snapshot.stat().st_mtime < expired and not process_alive(int(match[1])):
            shutil.rmtree(snapshot)


def worker_keys(source):
    exact = []
    warmup = []
    for file in sorted(source.rglob("*.py")):
        name = file.relative_to(source).as_posix()
        prefix = name.encode() + b"\0"
        data = file.read_bytes()
        exact.append(prefix + data)
        if name == "simple_memory_models/__init__.py":
            # Freeze only the release metadata for readiness. Using the last
            # legacy version preserves its successful warm-up markers in place.
            data = re.sub(
                rb'(?m)^__version__ = "[^"\r\n]+"(?=\r?$)',
                b'__version__ = "6.1.1"',
                data,
                count=1,
            )
        warmup.append(prefix + data)
    return digest(*exact), digest(*warmup)


def worker_sources(root, pid):
    source = PROJECT / "src"
    key, warmup_key = worker_keys(source)
    target = root / "workers" / key
    with locked(target.with_suffix(".lock")):
        if not (target / ".ready").is_file():
            # Only consume the disposable copy created by the Node launcher.
            # Packaged Windows apps can resolve the snapshot through a redirected root.
            if not PROJECT.name.startswith("snapshot-") or not PROJECT.parent.samefile(root):
                raise ValueError("Expected a private runtime snapshot")
            if target.exists():  # Incomplete copy left by an older installer.
                shutil.rmtree(target)
            (source / ".ready").touch()
            source.rename(target)
        register_use(target, pid)
    # Only the exact source path can be used to launch or lease a worker.
    return target, str(target.with_name(warmup_key))


def torch_requirements(packages: list[dict]) -> list[str]:
    # Let uv evaluate the lock's platform markers against the target interpreter.
    (project,) = (pkg for pkg in packages if pkg["name"] == "simple-memory-models")
    requirements = []
    for dep in project["dependencies"]:
        if dep["name"] == "torch":
            marker = f"; {dep['marker']}" if "marker" in dep else ""
            requirements.append(f"torch=={dep['version']}{marker}")
    if not requirements:
        raise ValueError("Missing locked torch dependency")
    return requirements


def environment_key(lock: str, backend: str) -> str:
    # Updating the npm release version also updates the editable project's
    # version. The environment installs only its dependencies.
    dependency_lock = re.sub(
        r'(name = "simple-memory-models"\nversion = ")[^"]+', r"\g<1>project", lock, count=1
    )
    optimizer = PROJECT / "optimize_imports.py"
    # 3.15.1 hashed its entire bootstrap file. Freeze those exact bytes as the
    # v1 salt (git show 17e1779:python/bootstrap_runtime.py). Never execute them.
    # Drop the archive when the environment format next changes.
    salt = (
        gzip.decompress(Path(__file__).with_name("environment-v1.gz").read_bytes())
        if ENVIRONMENT_SCHEMA_VERSION == 1
        else str(ENVIRONMENT_SCHEMA_VERSION).encode()
    )
    return digest(
        dependency_lock.encode(),
        optimizer.read_bytes(),
        salt,
        os.fsencode(sys.executable),
        sys.version.encode(),
        backend.encode(),
    )


def worker_launch_path(python: Path) -> Path:
    """Avoid repeated app-data redirection on Windows during Python imports."""
    if not WINDOWS:
        return python
    try:
        environment = python.parent.parent
        physical = environment.resolve(strict=True)
        if physical != environment:
            # A matching launcher alone can be shared by unrelated virtual environments.
            launcher = python.relative_to(environment)
            for entry in (launcher, "pyvenv.cfg", "Lib/site-packages"):
                if not (environment / entry).samefile(physical / entry):
                    return python
            return physical / launcher
    except (OSError, RuntimeError):
        # Resolution can fail on inaccessible paths or junction loops.
        pass
    return python


def provision(root, pid):
    try:
        prune_snapshots(root)
    except OSError as error:
        report(f"Could not remove abandoned snapshots: {error}")
    backend = torch_backend()
    lock = (PROJECT / "uv.lock").read_text(encoding="utf-8")
    key = environment_key(lock, backend)
    optimizer = PROJECT / "optimize_imports.py"
    environment = root / "environments" / key
    python = environment / ("Scripts" if WINDOWS else "bin") / f"python{EXE}"
    ready = environment.with_suffix(".ready")
    with locked(environment.with_suffix(".lock")):
        if not ready.is_file() or not python.is_file():
            uv = os.environ["SIMPLE_MEMORY_UV"]
            env = {**os.environ, "UV_PROJECT_ENVIRONMENT": str(environment)}
            if WINDOWS:
                # uv can route a new venv's launchers through the managed Python
                # junction even when given the patch-level executable.
                run([sys.executable, "-I", "-m", "venv", "--without-pip", "--clear", environment])
            sync = [
                uv,
                "sync",
                "--project",
                PROJECT,
                "--locked",
                "--no-dev",
                "--no-install-project",
                "--no-config",
                "--python",
                sys.executable,
            ]
            report("Preparing locked Python dependencies")
            if backend == "platform":
                run(sync, env=env)
            else:
                # The selected PyTorch wheel brings its own accelerator
                # dependencies. Avoid downloading the default CUDA build first.
                packages = tomllib.loads(lock)["package"]
                run(without_torch(sync, packages), env=env)
                report(f"Selecting PyTorch backend ({backend})")
                install_torch(uv, python, backend, packages, sync, env)
            run([python, optimizer])
            run([python, "-c", "import torch; print(torch.__version__)"])
            ready.touch()
        register_use(environment, pid)
    worker, warmup_identity = worker_sources(root, pid)
    for current in (environment, worker):
        try:
            prune_unused(current)
        except OSError as error:
            report(f"Could not remove unused model runtime files: {error}")
    return {
        # Preserve the original environment path for the model readiness key.
        "pythonExecutablePath": str(python),
        "pythonLaunchPath": str(worker_launch_path(python)),
        "pythonProjectPath": str(worker),
        "warmupIdentity": warmup_identity,
    }


def without_torch(sync, packages):
    omitted = [
        package["name"]
        for package in packages
        if package["name"] in ("torch", "triton")
        or package["name"].startswith(("cuda-", "nvidia-"))
    ]
    skip = [value for name in sorted(set(omitted)) for value in ("--no-install-package", name)]
    return [*sync, *skip]


def install_backend(uv, python, backend, packages):
    run(
        [
            uv,
            "pip",
            "install",
            "--python",
            python,
            "--torch-backend",
            backend,
            "--only-binary",
            "torch",
            *torch_requirements(packages),
        ]
    )


def install_torch(uv, python, backend, packages, sync, env):
    if backend.startswith(("windows-rocm10.0.0:", "linux-rocm7.2:")):
        try:
            install_radeon(uv, python, backend, packages)
        except (ValueError, subprocess.SubprocessError) as error:
            check_cancelled()
            report(f"ROCm setup failed ({error}). Restoring CPU build")
            if backend.startswith("linux-"):
                # The default Linux wheel can bring in CUDA. Remove ROCm first,
                # including its local-version Torch wheel, then request CPU explicitly.
                run(without_torch(sync, packages), env=env)
                run(
                    [
                        uv,
                        "pip",
                        "install",
                        "--python",
                        python,
                        "--torch-backend",
                        "cpu",
                        "--reinstall-package",
                        "torch",
                        *torch_requirements(packages),
                    ]
                )
            else:
                run([*sync, "--reinstall-package", "torch"], env=env)
        return
    try:
        install_backend(uv, python, backend, packages)
    except subprocess.CalledProcessError:
        if os.environ.get("SIMPLE_MEMORY_TORCH_BACKEND") not in (None, "", "auto"):
            raise
        report("Using the locked PyTorch distribution")
        run(sync, env=env)


if __name__ == "__main__":
    if "--watch-parent" in sys.argv:
        threading.Thread(target=watch_parent, daemon=True).start()
    try:
        pid = int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2].isdecimal() else os.getppid()
        print(json.dumps(provision(Path(sys.argv[1]).resolve(), pid)), flush=True)
    except InterruptedError:
        sys.exit(1)
