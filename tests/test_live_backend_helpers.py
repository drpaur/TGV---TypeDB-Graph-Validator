"""Offline unit tests for TGV's Docker-free native TypeDB live test harness."""

from __future__ import annotations

from pathlib import Path

import pytest

from _live_typedb import build_native_typedb_args, resolve_native_typedb_server_cmd, validate_port


def test_validate_port_forbids_reserved_ports() -> None:
    for bad in (1728, 1729, 1730, 1731, 1732, 80, 70000):
        with pytest.raises(ValueError, match="Refusing TypeDB port"):
            validate_port(bad)
    validate_port(1799)


def test_native_typedb_server_cmd_and_low_ram_args(tmp_path: Path) -> None:
    dist_dir = tmp_path / "typedb_dist"
    server_dir = dist_dir / "server"
    server_dir.mkdir(parents=True)
    server_exe = server_dir / "typedb_server_bin.exe"
    server_exe.write_bytes(b"")
    wrapper_bat = dist_dir / "typedb.bat"
    wrapper_bat.write_text("@echo off\n", encoding="utf-8")

    assert resolve_native_typedb_server_cmd(server_exe) == [str(server_exe)]
    assert resolve_native_typedb_server_cmd(dist_dir) == [str(server_exe)]
    assert resolve_native_typedb_server_cmd(wrapper_bat) == [str(server_exe)]

    solo_dir = tmp_path / "solo"
    solo_dir.mkdir()
    solo_wrapper = solo_dir / "typedb"
    solo_wrapper.write_text("#!/bin/sh\n", encoding="utf-8")
    assert resolve_native_typedb_server_cmd(solo_wrapper) == [str(solo_wrapper), "server"]

    with pytest.raises(FileNotFoundError):
        resolve_native_typedb_server_cmd(tmp_path / "missing_typedb")

    data_dir = tmp_path / "data"
    log_dir = tmp_path / "logs"
    args = build_native_typedb_args(dist_dir, host="127.0.0.1", port=1799, data_dir=data_dir, log_dir=log_dir)
    assert args[0] == str(server_exe)
    assert "--server.listen-address=127.0.0.1:1799" in args
    assert "--server.http.enabled=false" in args
    assert "--server.admin.enabled=false" in args
    assert "--diagnostics.monitoring.enabled=false" in args
    assert "--diagnostics.reporting.metrics=false" in args
    assert "--diagnostics.reporting.errors=false" in args
    assert f"--storage.data-directory={data_dir}" in args
    assert f"--logging.directory={log_dir}" in args
    assert "--storage.rocksdb.cache-size=64mb" in args
    assert "--storage.rocksdb.write-buffers-limit=32mb" in args

    with pytest.raises(ValueError, match="Refusing TypeDB port"):
        build_native_typedb_args(dist_dir, port=1729, data_dir=data_dir, log_dir=log_dir)
