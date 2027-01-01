"""The app owns its keys. A binding may address exactly one domain identity."""

import asyncio
import base64
import json
import shlex
from dataclasses import replace
from pathlib import Path

import pytest

from domain_agent_server.binding import (
    BindingRefused,
    CommandService,
    DomainUser,
    WorkspaceCheck,
    WorkspaceSession,
    WorkspaceStatus,
)
from domain_agent_server.files import MAX_FILE, FileRefused, original, request
from domain_agent_server.lease_command import LeaseCommand
from domain_agent_server.redactor import Redactor


@pytest.fixture
def user(tmp_path: Path) -> DomainUser:
    credentials = tmp_path / "endpoint"
    credentials.mkdir(mode=0o700)
    for name in ("identity", "contact", "known_hosts"):
        (credentials / name).write_bytes(b"fixture")
        (credentials / name).chmod(0o600)
    return DomainUser(
        "00000000-0000-4000-8000-000000000005",
        "labalpha",
        "fixture",
        22022,
        credentials,
        Path("/opt/fixture"),
        contact_binding="10000000-0000-4000-8000-000000000005",
    )


def test_explicit_connection_policy(user: DomainUser):
    argv = user.command()
    transfer = user.command(operation="input")
    assert user.command(operation="whoami") == (
        *argv[:-1],
        "/usr/local/bin/domain --require-version 1 whoami",
    )
    assert transfer[:-1] == argv[:-1]
    assert (
        transfer[-1]
        == "/usr/local/bin/domain --require-version 1 whoami && exec /usr/local/bin/domain --require-version 1 input"
    )
    assert argv[0] == "/usr/bin/ssh"
    for opt in (
        "BatchMode=yes",
        "StrictHostKeyChecking=yes",
        "IdentityAgent=none",
        "GlobalKnownHostsFile=/dev/null",
        "ClearAllForwardings=yes",
        "IdentitiesOnly=yes",
        f"UserKnownHostsFile={user.credentials}/known_hosts",
    ):
        assert opt in argv
    assert str(user.credentials / "identity") in argv
    assert argv[-1].startswith("/usr/local/bin/domain --require-version 1 whoami && exec ")
    assert str(user.credentials) not in argv[-1]
    scoped = replace(user, lease_resources=("repository",))
    remote = scoped.command(operation=LeaseCommand("list"))
    assert remote[:-1] == argv[:-1]
    assert (
        remote[-1]
        == '/usr/local/bin/domain --require-version 1 whoami && read -r reply && test "$reply" = confirmed && exec /usr/local/bin/domain --require-version 1 binding list'
    )


def test_workspace_status_confirms_assigned_login_without_standing_resource(user: DomainUser):
    ticket = "00000000-0000-4000-8000-000000000007"
    assert not user.lease_resources
    cmd = user.command(operation=WorkspaceStatus("workspaces", ticket))
    assert cmd[:-1] == user.command(operation="whoami")[:-1]
    assert cmd[-1] == (
        '/usr/local/bin/domain --require-version 1 whoami && read -r reply && test "$reply" = confirmed && exec '
        f"/usr/local/bin/domain --require-version 1 lease status --resource workspaces --id {ticket} 2>&1"
    )


def test_workspace_check_uses_only_assigned_login_and_home(user: DomainUser):
    request = "00000000-0000-4000-8000-000000000007"
    generation = "00000000-0000-4000-8000-000000000008"
    cmd = user.command(operation=WorkspaceCheck("workspaces", request, generation, "access"))
    assert cmd[:-1] == user.command(operation="whoami")[:-1]
    assert cmd[-1] == (
        '/usr/local/bin/domain --require-version 1 whoami && read -r reply && test "$reply" = confirmed && exec '
        f"/usr/local/bin/domain --require-version 1 lease ssh --resource workspaces --id {request} "
        f"--directory {user.home}/access --check-generation {generation} 2>&1"
    )


def test_new_binding_requires_explicit_empty_group_set(user: DomainUser):
    async def run(groups: object, fresh: bool):
        reader = asyncio.StreamReader()
        record = {"identity": user.identity, "name": user.name, "groups": groups}
        reader.feed_data(json.dumps({"version": 1, "user": record}).encode() + b"\n")
        await user.confirm(reader, fresh=fresh)

    asyncio.run(run({}, True))
    asyncio.run(run({"group": "identity"}, False))
    for wrong in (None, list[str](), {"group": "identity"}):
        with pytest.raises(BindingRefused):
            asyncio.run(run(wrong, True))


def test_no_shell_fragments_or_option_injection(user: DomainUser):
    for bad in ("-option", "host name", "$(value)", "host\n", "../peer"):
        with pytest.raises(BindingRefused):
            replace(user, host=bad)
        with pytest.raises(BindingRefused):
            replace(user, name=bad)
    for path in (Path("/opt/x;true"), Path("relative"), Path("/opt/../bin")):
        with pytest.raises(BindingRefused):
            replace(user, package=path)
    with pytest.raises(BindingRefused):
        replace(user, identity="labalpha")
    with pytest.raises(BindingRefused):
        replace(user, port=True)


def test_missing_or_loosely_protected_credentials_refused(user: DomainUser):
    path = user.credentials / "identity"
    path.chmod(0o640)
    with pytest.raises(BindingRefused):
        user.command()
    path.unlink()
    with pytest.raises(BindingRefused):
        user.command()
    path.symlink_to("known_hosts")
    with pytest.raises(BindingRefused):
        user.command()


def test_identity_and_version_checked_before_rpc(user: DomainUser):
    async def receive(version: object, login: str, identity: str) -> None:
        reader = asyncio.StreamReader()
        message = {"version": version, "user": {"name": login, "identity": identity}}
        reader.feed_data(json.dumps(message).encode() + b"\n")
        await user.confirm(reader)

    asyncio.run(receive(1, user.name, user.identity))
    for version in (True, 2, "1"):
        with pytest.raises(BindingRefused):
            asyncio.run(receive(version, user.name, user.identity))
    with pytest.raises(BindingRefused):
        asyncio.run(receive(1, "peer", user.identity))
    with pytest.raises(BindingRefused):
        asyncio.run(receive(1, user.name, "00000000-0000-4000-8000-000000000099"))


def test_no_path_traversal_or_inherited_scopes(user: DomainUser):
    scope = user.home
    for path in (
        scope,
        Path("/tmp/example"),
        scope / "../other",
        Path("relative"),
        scope / "null\x00byte",
    ):
        with pytest.raises(FileRefused):
            request(scope, path, write=False)
    read = request(scope, scope / "with space", write=False)
    assert read["path"] == (scope / "with space").as_uri()
    assert read != request(scope, scope / "with space", write=True)


def test_file_bytes_are_original_or_refused_even_when_mask_would_look_identical():
    rules = Redactor([b"***", b"mark"])
    for safe in (b"", b"**", b"\xff\x00mar"):
        assert original(base64.b64encode(safe).decode(), rules) == safe
    for blocked in (b"***", b"before mark", b"x" * (MAX_FILE + 1)):
        with pytest.raises(FileRefused):
            original(base64.b64encode(blocked).decode(), rules)
    for invalid in (False, "AA==\n", "not base64", "YWJ="):
        with pytest.raises(FileRefused):
            original(invalid, rules)


def test_execution_units_belong_to_one_command(user: DomainUser):
    first, second = CommandService(), CommandService()
    assert first.name != second.name
    assert first.name.startswith("codex-command-") and first.name.endswith(".service")
    launch = first.launch(user.package / "bin/codex")
    assert user.command(operation=first)[
        -1
    ] == "/usr/local/bin/domain --require-version 1 whoami && exec " + shlex.join(launch)
    assert {
        "--user",
        "--wait",
        "--pipe",
        "--collect",
        "--unit=" + first.name,
        "--property=KillMode=control-group",
    } <= set(launch)
    assert launch[-4:] == ("/opt/fixture/bin/codex", "exec-server", "--listen", "stdio")
    assert first.cleanup() == ("/usr/bin/python3", "-ISB", "-", first.name)
    assert first.program() == second.program() and first.program()
    assert first.name not in user.command()[-1]


@pytest.mark.parametrize("action", ["claim", "connect", "release"])
def test_workspace_session_is_a_confirmed_personal_operation(user: DomainUser, action: str):
    owner = "00000000-0000-4000-8000-000000000001"
    generation = "00000000-0000-5000-8000-000000000002"
    ticket = "00000000-0000-4000-8000-000000000003"
    offer = "00000000-0000-4000-8000-000000000004"
    op = WorkspaceSession(action, "development", owner, generation, ticket, offer)
    cmd = user.command(operation=op)
    assert cmd[:-1] == user.command(operation="whoami")[:-1]
    assert cmd[-1] == (
        '/usr/local/bin/domain --require-version 1 whoami && read -r reply && test "$reply" = confirmed && exec '
        f"/usr/local/bin/domain --require-version 1 workspace {action} --target development "
        f"--owner {owner} --generation {generation} --id {ticket} --offer {offer} 2>&1"
    )
