"""Offline release assembly, authority boundaries and truthful live checks."""

import base64
import configparser
import hashlib
import io
import os
import zipfile
from pathlib import Path
from unittest.mock import patch

import pytest
from domain_devtools.administration import Revision
from domain_devtools.components import scope

from domain_agent_server import controller
from domain_agent_server_maintenance import activation as target
from tools.administration import PLACEMENTS
from tools.runtime import bundle, dependency

UNIT = (Path(__file__).resolve().parents[2] / "deploy/domain-agent-server.service").read_text()


def wheel(name: str = "websockets/__init__.py") -> bytes:
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        archive.writestr(name, b"")
    return data.getvalue()


def release() -> target.Release:
    data = bundle(wheel("domain_agent_server/__init__.py"), wheel())
    return target.Release(
        "a" * 40, base64.b64encode(data).decode(), hashlib.sha256(data).hexdigest(), UNIT, "YQ=="
    )


@pytest.mark.parametrize(
    "path, shared",
    [
        ("pyproject.toml", True),
        ("uv.lock", True),
        ("packages/domain-agent-server-ingress/pyproject.toml", False),
        ("packages/domain-agent-server-maintenance/pyproject.toml", False),
    ],
)
def test_package_authority(path: str, shared: bool):
    root = Path(__file__).resolve().parents[2]
    before = Revision(root, "a" * 40)
    after = Revision(root, "b" * 40)
    with patch.object(Revision, "changes_since", return_value=(path,)):
        required = scope(PLACEMENTS, "review", before, after).required
    assert required == ({"operational", "administrative"} if shared else {"operational"})


def test_package_reproducible_and_isolated():
    files = {
        "domain_agent_server/controller.py": b"example",
        "domain_agent_server/__init__.py": b"",
    }
    app = [wheel(name) for name in files]
    archive = bundle(*app, wheel())
    assert archive == bundle(*reversed(app), wheel())
    with zipfile.ZipFile(io.BytesIO(archive)) as source:
        assert set(source.namelist()) == {*files, "websockets/__init__.py", "__main__.py"}
        assert source.read("__main__.py").startswith(
            b"from domain_agent_server.controller import main"
        )
    for name in (
        "__main__.py",
        "/tmp/out",
        "websockets/../../other",
        "domain_agent_server/controller.py",
        "dep/lib.so",
        "x.data/a",
    ):
        with pytest.raises(ValueError):
            bundle(*app, wheel(name))


def test_dependency_requires_the_locked_bytes(tmp_path: Path):
    data = wheel()
    path = tmp_path / "websockets-1.0-py3-none-any.whl"
    lock = f"""[[package]]
name="websockets"
version="1.0"
wheels=[{{url="https://example.invalid/{path.name}",hash="sha256:{hashlib.sha256(data).hexdigest()}",size={len(data)}}}]
"""
    path.write_bytes(data)
    assert dependency(lock, path) == data
    path.write_bytes(b"!" * len(data))
    with pytest.raises(ValueError):
        dependency(lock, path)


def test_revision_integrity_and_drain():
    item = release()
    assert b"KillMode=mixed" in item.service and b"TimeoutStopSec=infinity" in item.service
    assert b"ExecStart=/usr/bin/python3 -IB" in item.service
    assert item.path.name.encode() in item.service and b"@" not in item.service
    for revision in ("main", "../" + "0" * 37, "a" * 40):
        with pytest.raises(target.Refusal):
            target.Release(revision, "YQ==", "0" * 64, UNIT, "YQ==")


def test_failed_controller_has_bounded_restart_and_clean_exit_stays_stopped():
    unit = configparser.ConfigParser(interpolation=None)
    unit.read_string(release().service.decode())
    assert unit["Service"]["Restart"] == "on-failure"
    assert unit["Service"]["RestartSec"] == "5s"
    assert unit["Unit"]["StartLimitIntervalSec"] == "120s"
    assert unit["Unit"].getint("StartLimitBurst") == 4


def test_live_checks_release_bytes_and_listener_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.chdir(tmp_path)
    item = release()
    target.ROOT.mkdir(parents=True, mode=0o700)
    target.UNIT.parent.mkdir(parents=True)
    target.publish(item.path, item.archive)
    target.publish(item.companion, item.maintenance)
    target.publish(target.UNIT, item.service)
    properties = {
        "ActiveState": "active",
        "FragmentPath": str(target.UNIT.absolute()),
        "NeedDaemonReload": "no",
        "MainPID": "42",
        "UnitFileState": "enabled",
    }
    with (
        patch.object(target, "property_value", side_effect=properties.__getitem__),
        patch.object(target, "controller", return_value=True) as control,
    ):
        item.live()
        control.assert_called_once_with(item.path, "health", "--pid", "42")
        control.return_value = False
        with pytest.raises(target.Refusal, match="runtime"):
            item.live()
        item.path.write_bytes(b"other")
        with pytest.raises(target.Refusal, match="release"):
            item.live()
        item.path.unlink()
        item.path.symlink_to(target.UNIT.absolute())
        with pytest.raises(target.Refusal, match="release"):
            item.live()


def test_active_replacement_and_foreign_unit_refusals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.chdir(tmp_path)
    item = release()
    target.UNIT.parent.mkdir(parents=True)
    properties = {"ActiveState": "active", "FragmentPath": str(target.UNIT.absolute())}
    with (
        patch.object(item, "preflight"),
        patch.object(target, "property_value", side_effect=properties.__getitem__),
        patch.object(target, "systemctl") as command,
    ):
        target.UNIT.write_text("unowned")
        with pytest.raises(target.Refusal, match="foreign unit"):
            item.deploy(True)
        target.UNIT.write_bytes(item.service)
        with pytest.raises(target.Refusal, match="active controller"):
            item.deploy(False)
        assert not item.path.exists()
        command.assert_not_called()


@pytest.mark.parametrize("case", ["success", "changed", "wrong", "not-stopped", "pid"])
def test_explicit_replacement_only_for_this_invocation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
):
    run = tmp_path / str(os.geteuid())
    run.mkdir(mode=0o700)
    monkeypatch.setattr(target, "USER_RUN", tmp_path)
    monkeypatch.setattr(controller, "USER_RUN", tmp_path)
    generation = "b" * 32
    monkeypatch.setenv("INVOCATION_ID", generation)
    assert not controller.replacement_requested()
    generations = iter(
        [
            "../other" if case == "wrong" else generation,
            "a" * 32 if case == "changed" else generation,
        ]
    )
    calls: list[str] = []

    def read(key: str):
        if key == "InvocationID":
            return next(generations)
        if key == "ActiveState":
            return "active" if case == "not-stopped" else "inactive"
        assert key == "MainPID"
        return "3" if case == "pid" else "0"

    def stop(operation: str, unit: str):
        assert operation == "stop" and unit == target.SERVICE
        assert controller.replacement_requested()
        monkeypatch.setenv("INVOCATION_ID", "c" * 32)
        assert not controller.replacement_requested()
        monkeypatch.setenv("INVOCATION_ID", generation)
        calls.append(operation)
        return ""

    monkeypatch.setattr(target, "property_value", read)
    monkeypatch.setattr(target, "systemctl", stop)
    if case == "success":
        target.stop_for_replacement()
    else:
        with pytest.raises(target.Refusal, match="active controller"):
            target.stop_for_replacement()
    assert calls == ([] if case in ("changed", "wrong") else ["stop"])
    assert not controller.replacement_requested() and not list(run.iterdir())
