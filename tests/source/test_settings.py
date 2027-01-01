"""Consumer-side controller state and policy, with synthetic files only."""

import base64
import io
import json
import os
import sys
from contextlib import closing
from pathlib import Path

import pytest

from domain_agent_server import controller
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import BindingRefused
from domain_agent_server.models import Choice
from domain_agent_server.settings import Settings
from domain_agent_server.stock import Message, ProtocolError
from tools.synthetic import installation, seed

ID = "00000000-0000-4000-8000-000000000001"
GRANT = "00000000-0000-4000-8000-000000000002"
MARKER = b"protected test bytes"


def private(path: Path, data: object) -> None:
    path.write_text(json.dumps(data))
    path.chmod(0o600)


def configuration(home: Path, **changes: object) -> Message:
    return {
        "version": 2,
        "package": "/opt/fixture",
        "socket": "/run/fixture/socket",
        "loginUid": os.geteuid() + 1,
        "clientKeys": [],
        "installation": installation(),
        "users": [user(home)],
        **changes,
    }


def user(home: Path, **changes: object) -> Message:
    return {
        "identity": ID,
        "contactBinding": "10000000-0000-4000-8000-000000000001",
        "name": "labalpha",
        "host": "fixture",
        "port": 22022,
        "credentials": str(home / "example"),
        **changes,
    }


@pytest.fixture
def home(tmp_path: Path) -> Path:
    tmp_path.chmod(0o700)
    (tmp_path / ".codex").mkdir(mode=0o700)
    (tmp_path / "example").mkdir(mode=0o700)
    for name in ("identity", "contact", "known_hosts"):
        private(tmp_path / "example" / name, "synthetic")
    config = tmp_path / ".codex" / "config.toml"
    config.write_text("[analytics]\nenabled=false\n")
    config.chmod(0o600)
    private(tmp_path / "controller.json", configuration(tmp_path))
    private(tmp_path / "literals.json", [base64.b64encode(MARKER).decode("ascii")])
    return tmp_path


def test_usage_meters_are_part_of_verified_settings(home: Path):
    assert not Settings.read(home).usage_buckets
    private(home / "controller.json", configuration(home, usageBuckets={"model": "meter"}))
    settings = Settings.read(home)
    assert settings.usage_buckets == (("model", "meter"),)
    settings.prepare()
    private(home / "controller.json", configuration(home, usageBuckets={"model": "another"}))
    with pytest.raises(BindingRefused):
        Settings.read(home).verify()


def test_repeated_preparation_only_uses_the_installed_package(home: Path):
    settings = Settings.read(home)
    with pytest.raises(FileNotFoundError):
        settings.verify()
    settings.prepare()
    settings.verify()
    assert settings.daily_limit == 48 and len(settings.users) == 1
    assert not settings.users[0].network_access and settings.users[0].wake_binding is None
    assert settings.rules.stream().feed(MARKER)[0] == b"*" * len(MARKER)
    policy = home / ".codex" / "environments.toml"
    contents = policy.read_bytes()
    assert contents == b"include_local = false\n"
    assert MARKER not in contents and b"example" not in contents and b"synthetic" not in contents
    assert policy.stat().st_mode & 0o777 == 0o600
    settings.prepare()
    assert policy.read_bytes() == contents
    policy.write_text("include_local = true\n")
    with pytest.raises(ValueError):
        Settings.read(home).verify()


@pytest.mark.parametrize(
    "config",
    [
        '[mcp_servers.pipe]\ncommand="/usr/bin/true"',
        '[mcp_servers.remote]\nurl="http://127.0.0.1:1/mcp"',
        '[profiles.other.mcp_servers.pipe]\ncommand="fixture"',
        'mcp_servers.fixture.url="https://example.invalid/mcp"',
        "mcp_servers=[]",
        "[broken",
    ],
)
def test_refuse_direct_tools_before_stock_start(home: Path, config: str):
    (home / ".codex/config.toml").write_text(config)
    with pytest.raises(BindingRefused) as failure:
        Settings.read(home)
    assert not str(failure.value)
    assert not (home / ".codex/environments.toml").exists()


def test_do_not_constrain_provider_or_model_choices(home: Path):
    (home / ".codex/config.toml").write_text(
        'model="fixture"\n[mcp_servers]\n[profiles.example]\nmodel="another"\n'
        '[model_providers.test]\nname="Test"\nbase_url="http://127.0.0.1:1/v1"'
    )
    Settings.read(home).prepare()
    Settings.read(home).verify()


def test_prepared_policy_and_input_versions_must_agree(home: Path):
    Settings.read(home).prepare()
    private(
        home / "controller.json",
        configuration(
            home,
            users=[
                user(home, networkAccess=True, wakeBinding=GRANT, leaseResources=["repository"])
            ],
            dailyWakeLimit=0,
        ),
    )
    settings = Settings.read(home)
    assert (
        settings.users[0].lease_resources == ("repository",)
        and settings.users[0].wake_binding == GRANT
        and settings.users[0].network_access
        and settings.daily_limit == 0
    )
    with pytest.raises(BindingRefused):
        settings.verify()
    settings.prepare()
    settings.verify()
    private(home / "literals.json", ["QUJD"])
    with pytest.raises(BindingRefused):
        Settings.read(home).verify()
    Settings.read(home).prepare()
    (home / ".codex" / "config.toml").write_text("[features]\nunified_exec=true\n")
    with pytest.raises(BindingRefused):
        Settings.read(home).verify()


@pytest.mark.parametrize(
    "key,value",
    [
        ("version", True),
        ("version", 1),
        ("loginUid", 0),
        ("loginUid", os.geteuid()),
        ("loginUid", True),
        ("installation", None),
        ("installation", installation() | {"inspectorUid": os.geteuid()}),
        ("installation", installation() | {"inspectorUid": os.geteuid() + 1}),
        ("installation", installation() | {"publisherUid": os.geteuid() + 1}),
        ("clientKeys", None),
        ("clientKeys", ["invalid"]),
        ("socket", "relative"),
        ("socket", "/run/../tmp/socket"),
        ("users", []),
        ("dailyWakeLimit", -1),
        ("dailyWakeLimit", True),
        ("usageBuckets", None),
        ("usageBuckets", {"model": ""}),
        ("usageBuckets", {"model": True}),
        ("usageBuckets", {"model": " codex"}),
        ("extra", {}),
    ],
)
def test_invalid_settings(home: Path, key: str, value: object):
    private(home / "controller.json", {**configuration(home), key: value})
    with pytest.raises(BindingRefused):
        Settings.read(home)


@pytest.mark.parametrize(
    "key,value",
    [
        ("name", "root@invalid"),
        ("identity", "bad"),
        ("host", "/tmp/host"),
        ("port", False),
        ("networkAccess", 1),
        ("leaseResources", []),
        ("leaseResources", ["example", "example"]),
        ("leaseResources", ["a/b"]),
        ("leaseResources", ["bad name"]),
        ("leaseResources", True),
        ("wakeBinding", "bad"),
        ("contactBinding", "bad"),
        ("contactBinding", None),
        ("command", "private"),
    ],
)
def test_reject_malformed_binding(home: Path, key: str, value: object):
    private(home / "controller.json", configuration(home, users=[{**user(home), key: value}]))
    with pytest.raises(BindingRefused):
        Settings.read(home)


def test_no_duplicates_or_empty_redactor(home: Path):
    private(home / "controller.json", configuration(home, users=[user(home), user(home)]))
    with pytest.raises(BindingRefused):
        Settings.read(home)
    (home / "controller.json").write_text('{"version":2,"version":2}')
    with pytest.raises(ProtocolError):
        Settings.read(home)
    private(home / "controller.json", configuration(home))
    private(home / "literals.json", [])
    with pytest.raises(BindingRefused):
        Settings.read(home)


@pytest.mark.parametrize(
    "name",
    [
        "controller.json",
        "literals.json",
        ".codex/config.toml",
        "example/identity",
        "example/contact",
        "example/known_hosts",
    ],
)
def test_refuse_unprotected_or_aliased_files(home: Path, name: str):
    file = home / name
    file.chmod(0o640)
    with pytest.raises(BindingRefused):
        Settings.read(home)
    file.chmod(0o600)
    other = home / "alias"
    other.hardlink_to(file)
    with pytest.raises(BindingRefused):
        Settings.read(home)
    file.unlink()
    file.symlink_to(other)
    with pytest.raises(BindingRefused):
        Settings.read(home)


@pytest.mark.parametrize(
    "change",
    [
        {"client": "/tmp/client.py"},
        {"client": "/opt/test/../client.py"},
        {"client": "/opt/test/client.py;id"},
        {"operations": {"shell;id": "Bad"}},
        {"operations": {"inspect": ""}},
        {"operations": {}},
        {"resource": "other"},
        {"extra": True},
    ],
)
def test_ssh_route_is_specific_to_an_enrolled_resource(home: Path, change: Message):
    route: Message = {
        "resource": "repository",
        "client": "/opt/owner/client.py",
        "operations": {"inspect": "Read a setting."},
    }

    def publish(value: Message):
        private(
            home / "controller.json",
            configuration(home, users=[user(home, leaseResources=["repository"], sshLease=value)]),
        )

    publish(route)
    opts = Settings.read(home).users[0].ssh_lease
    assert opts is not None and opts.operations == (("inspect", "Read a setting."),)
    publish({**route, **change})
    with pytest.raises(BindingRefused):
        Settings.read(home)


def test_supervisor_status_under_controller_lock(
    home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    Settings.read(home).prepare()
    monkeypatch.setattr(sys, "argv", ["controller", "supervision-status", "--home", str(home)])
    line = (json.dumps({"thread": GRANT, "identity": ID}) + "\n").encode()
    with closing(Assignments(home)) as db:
        db.submit(ID, ID, None)
        seed(db, ID, ID, GRANT, Choice("synthetic", "high"))
        monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(line)))
        controller.main()
        output = capsys.readouterr()
        assert json.loads(output.out) == {
            "turn": "none",
            "continuation": "none",
            "action": "none",
            "failure": None,
            "delivery": "none",
            "unconfirmedCommand": False,
        }
        assert not output.err
        private(home / "controller.json", configuration(home, usageBuckets={"model": "changed"}))
        monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(line)))
        with pytest.raises(SystemExit, match="Controller unavailable"):
            controller.main()
        assert capsys.readouterr() == ("", "")
