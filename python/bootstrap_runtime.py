"""Provision the npm package's private Python runtime without pip or a shell."""

import errno
import hashlib
import io
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import urllib.request
import zipfile
from contextlib import contextmanager
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
WINDOWS = sys.platform == "win32"
EXE = ".exe" if WINDOWS else ""
CANCELLED = threading.Event()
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


def run(args, *, env=None):
    check_cancelled()
    with subprocess.Popen(args, env=env, stdin=subprocess.DEVNULL, stdout=sys.stderr) as child:
        while child.poll() is None:
            if CANCELLED.wait(0.2):
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                check_cancelled()
        if child.returncode:
            raise subprocess.CalledProcessError(child.returncode, args)


def uv_binary(root):
    if override := os.environ.get("SIMPLE_MEMORY_UV"):
        return shutil.which(override) or override
    manifest = json.loads((PROJECT / "uv-wheels.json").read_text(encoding="utf-8-sig"))
    arch = {"amd64": "x64", "x86_64": "x64", "aarch64": "arm64", "arm64": "arm64"}
    target = f"{sys.platform}-{arch.get(platform.machine().lower(), platform.machine())}"
    wheel = manifest["wheels"].get(target)
    if wheel is None:
        raise RuntimeError(f"No bundled uv download is available for {target}")
    folder = root / "tools" / manifest["version"]
    binary = folder / f"uv{EXE}"
    with locked(folder / "install.lock"):
        if not binary.is_file():
            report(f"Downloading uv {manifest['version']}")
            payload = bytearray()
            with urllib.request.urlopen(wheel["url"], timeout=60) as response:
                while len(payload) <= wheel["size"] and (chunk := response.read(64 * 1024)):
                    check_cancelled()
                    payload.extend(chunk)
            if (
                len(payload) != wheel["size"]
                or hashlib.sha256(payload).hexdigest() != wheel["sha256"]
            ):
                raise RuntimeError("The downloaded uv wheel failed its integrity check")
            with zipfile.ZipFile(io.BytesIO(payload)) as archive:
                (entry,) = [
                    name for name in archive.namelist() if name.endswith(f".data/scripts/uv{EXE}")
                ]
                with tempfile.NamedTemporaryFile(dir=folder, delete=False) as pending:
                    temporary = Path(pending.name)
                    pending.write(archive.read(entry))
                try:
                    temporary.chmod(0o700)
                    temporary.replace(binary)
                finally:
                    temporary.unlink(missing_ok=True)
    return binary


def torch_backend():
    if sys.platform == "darwin":
        return "platform"
    if override := os.environ.get("SIMPLE_MEMORY_TORCH_BACKEND", "").strip():
        return override
    try:
        result = subprocess.run(
            ["nvidia-smi", "--query-gpu=compute_cap", "--format=csv,noheader"],
            capture_output=True,
            check=True,
            text=True,
            timeout=10,
        )
        return "cu126" if any(float(row) < 7.5 for row in result.stdout.split()) else "auto"
    except (OSError, ValueError, subprocess.SubprocessError):
        return "auto"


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


def worker_sources(root, pid):
    source = PROJECT / "src"
    files = sorted(source.rglob("*.py"))
    contents = [(file.relative_to(source), file.read_bytes()) for file in files]
    key = digest(*(name.as_posix().encode() + b"\0" + data for name, data in contents))
    target = root / "workers" / key
    with locked(target.with_suffix(".lock")):
        if not (target / ".ready").is_file():
            for name, data in contents:
                destination = target / name
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes(data)
            (target / ".ready").touch()
        register_use(target, pid)
    return target


def provision(root, pid):
    backend = torch_backend()
    lock = (PROJECT / "uv.lock").read_text(encoding="utf-8")
    # Updating the npm release version also updates the editable project's
    # version. The environment installs only its dependencies.
    dependency_lock = re.sub(
        r'(name = "simple-memory-models"\nversion = ")[^"]+', r"\g<1>project", lock, count=1
    )
    optimizer = PROJECT / "optimize_imports.py"
    key = digest(
        dependency_lock.encode(),
        optimizer.read_bytes(),
        Path(__file__).read_bytes(),
        os.fsencode(sys.executable),
        sys.version.encode(),
        backend.encode(),
    )
    environment = root / "environments" / key
    python = environment / ("Scripts" if WINDOWS else "bin") / f"python{EXE}"
    ready = environment.with_suffix(".ready")
    with locked(environment.with_suffix(".lock")):
        if not ready.is_file() or not python.is_file():
            uv = uv_binary(root)
            env = {**os.environ, "UV_PROJECT_ENVIRONMENT": str(environment)}
            sync = [
                uv,
                "sync",
                "--project",
                PROJECT,
                "--locked",
                "--no-dev",
                "--no-install-project",
                "--no-config",
                "--no-managed-python",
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
                omitted = [
                    package["name"]
                    for package in packages
                    if package["name"] in ("torch", "triton")
                    or package["name"].startswith(("cuda-", "nvidia-"))
                ]
                skip = [
                    value
                    for name in sorted(set(omitted))
                    for value in ("--no-install-package", name)
                ]
                run([*sync, *skip], env=env)
                (project,) = [pkg for pkg in packages if pkg["name"] == "simple-memory-models"]
                torch = [dep for dep in project["dependencies"] if dep["name"] == "torch"]
                version = subprocess.check_output(
                    [
                        python,
                        "-c",
                        "import json, sys; from packaging.markers import Marker; "
                        "print(next(d['version'] for d in json.loads(sys.argv[1]) "
                        "if 'marker' not in d or Marker(d['marker']).evaluate()))",
                        json.dumps(torch),
                    ],
                    stdin=subprocess.DEVNULL,
                    timeout=30,
                    text=True,
                ).strip()
                report(f"Selecting PyTorch backend ({backend})")
                try:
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
                            f"torch=={version}",
                        ]
                    )
                except subprocess.CalledProcessError:
                    if os.environ.get("SIMPLE_MEMORY_TORCH_BACKEND") not in (None, "", "auto"):
                        raise
                    report("Using the locked PyTorch distribution")
                    run(sync, env=env)
            run([python, optimizer])
            run([python, "-c", "import torch; print(torch.__version__)"])
            ready.touch()
        register_use(environment, pid)
    worker = worker_sources(root, pid)
    for current in (environment, worker):
        try:
            prune_unused(current)
        except OSError as error:
            report(f"Could not remove unused model runtime files: {error}")
    return {"pythonExecutablePath": str(python), "pythonProjectPath": str(worker)}


if __name__ == "__main__":
    if "--watch-parent" in sys.argv:
        threading.Thread(target=watch_parent, daemon=True).start()
    try:
        pid = int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2].isdecimal() else os.getppid()
        print(json.dumps(provision(Path(sys.argv[1]).resolve(), pid)), flush=True)
    except InterruptedError:
        sys.exit(1)
