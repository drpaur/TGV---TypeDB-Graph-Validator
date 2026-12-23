"""Shared live TypeDB 3.x test harness supporting Docker, low-RAM native binary, and external server."""

from __future__ import annotations

import os
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

FORBIDDEN_PORTS = frozenset({1728, 1729, 1730, 1731, 1732})
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 1799
DEFAULT_IMAGE = "typedb/typedb:3.14.1"


def validate_port(port: int) -> None:
    """Validate that ``port`` is an allowed non-reserved TCP port (forbidding 1728-1732)."""
    if port in FORBIDDEN_PORTS or not (1024 <= port <= 65535):
        raise ValueError(
            f"Refusing TypeDB port {port}: ports 1728-1732 are reserved and forbidden, "
            f"and port must be in range 1024..65535."
        )


def resolve_native_typedb_server_cmd(server_bin: str | Path) -> list[str]:
    """Resolve a TypeDB 3.x directory, wrapper script, or server binary to a launch command.

    Prefers the direct ``server/typedb_server_bin[.exe]`` executable when present so
    terminating the process never leaves orphaned child processes on Windows.
    """
    p = Path(server_bin).expanduser()
    if not p.exists():
        raise FileNotFoundError(f"Native TypeDB server path not found: {p}")

    if p.is_dir():
        for rel in (
            Path("server") / "typedb_server_bin.exe",
            Path("server") / "typedb_server_bin",
            Path("typedb_server_bin.exe"),
            Path("typedb_server_bin"),
        ):
            cand = p / rel
            if cand.is_file():
                return [str(cand)]
        for wrapper in ("typedb.bat", "typedb"):
            cand = p / wrapper
            if cand.is_file():
                return [str(cand), "server"]
        raise FileNotFoundError(f"No TypeDB server executable found inside directory: {p}")

    if p.name.lower() in ("typedb.bat", "typedb"):
        for rel in (
            Path("server") / "typedb_server_bin.exe",
            Path("server") / "typedb_server_bin",
        ):
            sibling = p.parent / rel
            if sibling.is_file():
                return [str(sibling)]
        return [str(p), "server"]

    return [str(p)]


def build_native_typedb_args(
    server_bin: str | Path,
    *,
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    data_dir: str | Path,
    log_dir: str | Path,
    cache_size: str = "64mb",
    write_buffers_limit: str = "32mb",
) -> list[str]:
    """Build low-RAM command-line arguments for a disposable native TypeDB 3.14+ server."""
    validate_port(port)
    return [
        *resolve_native_typedb_server_cmd(server_bin),
        f"--server.listen-address={host}:{port}",
        "--server.http.enabled=false",
        "--server.admin.enabled=false",
        "--diagnostics.monitoring.enabled=false",
        "--diagnostics.reporting.metrics=false",
        "--diagnostics.reporting.errors=false",
        f"--storage.data-directory={Path(data_dir)}",
        f"--logging.directory={Path(log_dir)}",
        f"--storage.rocksdb.cache-size={cache_size}",
        f"--storage.rocksdb.write-buffers-limit={write_buffers_limit}",
    ]


def _stop_native_server(proc: subprocess.Popen[str], tmp_dir: tempfile.TemporaryDirectory[str]) -> None:
    try:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
    finally:
        for pipe in (proc.stdout, proc.stderr):
            if pipe is not None:
                try:
                    pipe.close()
                except OSError:
                    pass
        try:
            tmp_dir.cleanup()
        except OSError:
            pass


@contextmanager
def live_typedb_driver(
    container_name: str,
    port: int | None = None,
    *,
    image: str = DEFAULT_IMAGE,
    timeout_s: float = 45.0,
) -> Iterator[Any]:
    """Yield a connected TypeDB 3.x driver using external, native low-RAM, or Docker backend."""
    from typedb.driver import Credentials, DriverOptions, DriverTlsConfig, TypeDB  # type: ignore[import-untyped]

    eff_port = int(os.environ.get("TYPEDB_LIVE_PORT", str(DEFAULT_PORT))) if port is None else int(port)
    validate_port(eff_port)

    use_external = os.environ.get("TYPEDB_LIVE_EXTERNAL", "").strip().lower() in {"1", "true", "yes"}
    server_bin = os.environ.get("TYPEDB_SERVER_BIN") or None

    docker_started = False
    native_proc: subprocess.Popen[str] | None = None
    native_tmp: tempfile.TemporaryDirectory[str] | None = None
    driver: Any = None

    try:
        if use_external:
            backend = "external"
        elif server_bin is not None:
            backend = "native"
            native_tmp = tempfile.TemporaryDirectory(prefix=f"tgv_typedb_{eff_port}_")
            root = Path(native_tmp.name)
            data_dir = root / "data"
            log_dir = root / "logs"
            data_dir.mkdir(parents=True, exist_ok=True)
            log_dir.mkdir(parents=True, exist_ok=True)
            cmd = build_native_typedb_args(
                server_bin,
                host=DEFAULT_HOST,
                port=eff_port,
                data_dir=data_dir,
                log_dir=log_dir,
            )
            native_proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        else:
            backend = "docker"
            subprocess.run(["docker", "rm", "-f", container_name], capture_output=True, check=False)
            subprocess.run(
                [
                    "docker",
                    "run",
                    "-d",
                    "--rm",
                    "--name",
                    container_name,
                    "-p",
                    f"{DEFAULT_HOST}:{eff_port}:1729",
                    image,
                ],
                check=True,
                capture_output=True,
            )
            docker_started = True

        deadline = time.time() + timeout_s
        last_err: Exception | None = None
        while time.time() < deadline:
            if native_proc is not None and native_proc.poll() is not None:
                err_out = native_proc.stderr.read().strip() if native_proc.stderr is not None else ""
                raise RuntimeError(
                    f"Native TypeDB server exited prematurely (rc={native_proc.returncode}): {err_out}"
                )
            try:
                driver = TypeDB.driver(
                    f"{DEFAULT_HOST}:{eff_port}",
                    Credentials("admin", "password"),
                    DriverOptions(DriverTlsConfig.disabled()),
                )
                break
            except Exception as exc:  # noqa: BLE001
                last_err = exc
                time.sleep(0.5)
        if driver is None:
            raise RuntimeError(
                f"TypeDB ({backend}) failed to start on {DEFAULT_HOST}:{eff_port}: {last_err}"
            )

        yield driver
    finally:
        if driver is not None:
            try:
                driver.close()
            except Exception:  # noqa: BLE001
                pass
        if docker_started:
            subprocess.run(["docker", "rm", "-f", container_name], capture_output=True, check=False)
        if native_proc is not None and native_tmp is not None:
            _stop_native_server(native_proc, native_tmp)
