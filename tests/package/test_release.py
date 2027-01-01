"""Validate both deployable archives against the reviewed application checkout."""

import asyncio
import json
import os
import socket
import subprocess
import sys
import zipfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock

import pytest
from domain_devtools.administration import Revision, Target
from domain_devtools.placement import Publisher

from domain_agent_server import delegation
from domain_agent_server.assignments import Assignments
from domain_agent_server.installation import Installation
from domain_agent_server_maintenance.activation import Release
from tools.administration import package
from tools.runtime import build
from tools.synthetic import SITE, installation


def isolated_import(archive: Path, module: str) -> None:
    subprocess.run(
        [
            sys.executable,
            "-ISB",
            "-c",
            "import importlib, sys; sys.path.insert(0, sys.argv[1]); "
            "importlib.import_module(sys.argv[2])",
            str(archive),
            module,
        ],
        cwd=archive.parent,
        check=True,
        timeout=15,
        stdin=subprocess.DEVNULL,
        capture_output=True,
    )


def test_standalone_programs(pytestconfig: pytest.Config, tmp_path: Path):
    wheel = pytestconfig.getoption("wheel")
    if not isinstance(wheel, Path):
        raise pytest.UsageError("Pass --wheel with the locked websockets wheel")
    revision = Revision.current()
    payload = package(revision, wheel)
    assert payload == package(revision, wheel)
    release = Release(**payload)
    controller = tmp_path / release.path.name
    maintenance = tmp_path / release.companion.name
    controller.write_bytes(release.archive)
    maintenance.write_bytes(release.maintenance)

    with zipfile.ZipFile(controller) as runtime:
        names = set(runtime.namelist())
        assert "domain_notifications/receiver.py" in names
        assert "domain_delegation/transport.py" in names
        assert "domain_records/state.py" in names
        assert not any(
            name.startswith(
                (
                    "domain_approvals",
                    "domain_devtools",
                    "domain_recovery",
                    "domain_archive",
                    "tools/",
                )
            )
            for name in names
        )
        assert not any(name.endswith("direct_url.json") for name in names)
        for module in ("websockets", "domain_agent_server", "domain_agent_server_ingress"):
            notices = [
                name
                for name in names
                if name.startswith(module + "-") and name.endswith(".dist-info/licenses/LICENSE")
            ]
            assert len(notices) == 1
            assert b"Copyright" in runtime.read(notices[0])
            if module != "websockets":
                assert b"Codex Output Guard reference contributors" in runtime.read(
                    notices[0] + ".guard"
                )
        assert sum(name.endswith(".dist-info/METADATA") for name in names) == 7
        assert any(
            name.endswith(".dist-info/licenses/LICENSE")
            and name.startswith("domain_agent_server-")
            for name in names
        )
    with zipfile.ZipFile(maintenance) as recovery:
        assert json.loads(recovery.read("release.json")) == {
            key: value for key, value in payload.items() if key != "maintenance"
        }
        assert all(
            name in {"__main__.py", "release.json"}
            or name.startswith(
                (
                    "domain_agent_server_maintenance/",
                    "domain_config/",
                    "domain_records/",
                    "domain_recovery/",
                )
            )
            or ".dist-info/" in name
            for name in recovery.namelist()
        )
    verify_publication(controller, controller)
    isolated_import(controller, "domain_agent_server.controller")
    isolated_import(controller, "domain_notifications.receiver")
    isolated_import(controller, "domain_agent_server.notifications")
    isolated_import(maintenance, "domain_agent_server_maintenance.recovery")


def test_standalone_wheel(pytestconfig: pytest.Config, tmp_path: Path):
    wheel = pytestconfig.getoption("wheel")
    if not isinstance(wheel, Path):
        raise pytest.UsageError("Pass --wheel with the locked websockets wheel")
    directory = build(Revision.current(), wheel, tmp_path)
    runtime = tmp_path / "runtime"
    wheels = sorted(path.name.split("-")[0] for path in directory.glob("*.whl"))
    assert wheels == [
        "domain_agent_server",
        "domain_agent_server_ingress",
        "domain_config",
        "domain_delegation",
        "domain_notifications",
        "domain_records",
        "websockets",
    ]
    install(tmp_path, directory, "domain-agent-server", "domain_agent_server_ingress")
    (login_wheel,) = directory.glob("domain_agent_server_ingress-*.whl")
    verify_publication(runtime, login_wheel)
    verify_installed_enrollment(runtime)
    for module in (
        "domain_agent_server.controller",
        "domain_agent_server.native",
        "domain_agent_server.notifications",
    ):
        isolated_import(runtime, module)
    assert not (runtime / "domain_devtools").exists()
    assert not (runtime / "domain_approvals").exists()
    assert not (runtime / "domain_agent_server_administration").exists()


def install(work: Path, directory: Path, project: str, required: str) -> None:
    runtime = work / "runtime"
    command = [
        "uv",
        "pip",
        "install",
        "--python",
        sys.executable,
        "--offline",
        "--no-cache",
        "--no-index",
        "--only-binary",
        ":all:",
        "--find-links",
        directory,
        "--target",
        runtime,
        "--link-mode",
        "copy",
        "--strict",
        project,
    ]
    (dependency,) = directory.glob(required + "-*.whl")
    held = dependency.rename(work / dependency.name)
    try:
        refused = subprocess.run(command, cwd=work, capture_output=True, timeout=60)
        assert refused.returncode != 0 and required.replace("_", "-").encode() in refused.stderr
        assert not runtime.exists() or {path.name for path in runtime.iterdir()} <= {".lock"}
    finally:
        held.rename(dependency)
    subprocess.run(command, cwd=work, capture_output=True, check=True, timeout=60)


def verify_publication(runtime: Path, wheel: Path) -> None:
    # Exercise login publication from the deployed zip and a wheel installation.
    login = runtime.parent / "login.pyz"
    subprocess.run(
        [
            sys.executable,
            "-ISB",
            "-c",
            "import sys; from pathlib import Path; sys.path.insert(0, sys.argv[1]); "
            "from domain_agent_server.publication import archive; "
            "Path(sys.argv[2]).write_bytes(archive(Path('/opt/stock'),Path('/run/example/client.sock'),123,456,()))",
            runtime,
            login,
        ],
        cwd=runtime.parent,
        check=True,
        capture_output=True,
        timeout=15,
    )
    with zipfile.ZipFile(login) as published, zipfile.ZipFile(wheel) as source:
        names = {
            name
            for name in source.namelist()
            if (name.startswith("domain_agent_server_ingress/") and not name.endswith("/"))
            or (
                name.startswith("domain_agent_server_ingress-")
                and name.endswith(
                    (".dist-info/licenses/LICENSE", ".dist-info/licenses/LICENSE.guard")
                )
            )
        }
        assert "domain_agent_server_ingress/ingress.py" in names
        assert sum(".dist-info/licenses/" in name for name in names) == 2
        assert set(published.namelist()) == names | {"__main__.py", "client.json"}
        assert all(published.read(name) == source.read(name) for name in names)
    refused = subprocess.run(
        [sys.executable, "-ISB", login, "keys"],
        cwd=runtime.parent,
        capture_output=True,
        timeout=15,
    )
    assert refused.returncode == 126 and not refused.stdout and not refused.stderr


def test_standalone_maintenance(tmp_path: Path):
    directory = build(Revision.current(), "maintenance", tmp_path)
    assert sorted(path.name.split("-")[0] for path in directory.glob("*.whl")) == [
        "domain_agent_server_maintenance",
        "domain_config",
        "domain_records",
        "domain_recovery",
    ]
    install(tmp_path, directory, "domain-agent-server-maintenance", "domain_recovery")
    runtime = tmp_path / "runtime"
    isolated_import(runtime, "domain_agent_server_maintenance.recovery")
    for other in (
        "domain_agent_server",
        "domain_agent_server_ingress",
        "domain_devtools",
        "websockets",
    ):
        assert not (runtime / other).exists()


def verify_installed_enrollment(runtime: Path) -> None:
    route = SITE.route
    publisher = Publisher(Target("unconnected"), route.owner, route.generation)
    archive = runtime.parent / "publisher.pyz"
    archive.write_bytes(publisher.artifact(Revision.current()))
    profile = runtime.parent / "installation.json"
    profile.write_text(json.dumps(installation()))
    subprocess.run(
        [
            sys.executable,
            "-ISB",
            "-c",
            """
import sys
sys.path.insert(0,sys.argv[1])
import os, runpy
from pathlib import Path
from domain_delegation.enrollment import Enrollment, assignments
from domain_delegation.publisher import Service
from domain_delegation.transport import Publisher
from domain_agent_server.installation import Installation

site=Installation.read(Path(sys.argv[3]))
site.verify(sys.argv[4])
current=runpy.run_path(sys.argv[2],run_name="enrolled_publisher")["current"]
root=Path.cwd()/"authorities"
root.mkdir(mode=0o700)
registry=Enrollment(root,os.geteuid())
entry=Publisher(site.route,os.geteuid())
service=Service(site.route.owner,site.route.generation,registry)
registry.record.touch(mode=0o600,exist_ok=False)
registry.record.write_bytes(assignments((entry,)))
assert current(service)==entry
registry.record.write_bytes(assignments(()))
try:
    current(service)
except ValueError:
    pass
else:
    raise AssertionError("Withdrawn publisher still enrolled")
""",
            runtime,
            archive,
            profile,
            SITE.digest,
        ],
        cwd=runtime.parent,
        check=True,
        capture_output=True,
        timeout=15,
    )


def test_standalone_administration(tmp_path: Path):
    directory = build(Revision.current(), "administration", tmp_path)
    assert sorted(path.name.split("-")[0] for path in directory.glob("*.whl")) == [
        "domain_agent_server_administration",
        "domain_approvals",
        "domain_config",
        "domain_delegation",
        "domain_records",
    ]
    install(tmp_path, directory, "domain-agent-server-administration", "domain_approvals")
    runtime = tmp_path / "runtime"
    isolated_import(runtime, "domain_agent_server_administration.inspection")
    for other in (
        "domain_agent_server",
        "domain_agent_server_ingress",
        "domain_agent_server_maintenance",
        "domain_devtools",
        "domain_recovery",
        "websockets",
    ):
        assert not (runtime / other).exists()

    verify = Mock()
    local = Installation.parse(installation() | {"inspectorUid": os.geteuid()})
    endpoint = tmp_path / "binding.sock"
    example = Path("tools/inspection_example.py").resolve()
    with (
        closing(Assignments(tmp_path)) as db,
        socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as listener,
        ThreadPoolExecutor(1) as pool,
    ):
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        listener.settimeout(5)
        listener.bind(str(endpoint))
        listener.listen()

        def serve() -> None:
            peer, _ = listener.accept()
            with peer:
                peer.setblocking(False)
                asyncio.run(delegation.handle(local, peer, db, (), verify))

        done = pool.submit(serve)
        subprocess.run(
            [
                sys.executable,
                "-ISB",
                "-c",
                """
import os,runpy,sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from domain_agent_server_administration.controller import Controller
controller=Controller(Path(sys.argv[3]),os.geteuid(),sys.argv[4])
runpy.run_path(sys.argv[2])["exercise"](Path.cwd(),controller)
assert not any(name.split(".")[0] in {"domain_agent_server","domain_agent_server_maintenance","domain_devtools"} for name in sys.modules)
""",
                runtime,
                example,
                endpoint,
                local.digest,
            ],
            cwd=tmp_path,
            check=True,
            capture_output=True,
            timeout=15,
        )
        done.result(timeout=6)
        verify.assert_called_once_with()
