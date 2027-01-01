"""The login sees only its own enrollment and an isolated forced command."""

import base64
import io
import json
import os
import subprocess
import sys
import zipfile
from importlib.metadata import distribution
from pathlib import Path
from unittest.mock import patch

import pytest

from domain_agent_server.binding import BindingRefused
from domain_agent_server.publication import PROGRAM, Publication, archive, enrollment
from domain_agent_server_ingress.client_commands import UnsupportedCommand
from domain_agent_server_ingress.ingress import authenticated


def synthetic_key(number: int) -> str:
    wire = b"\x00\x00\x00\x0bssh-ed25519\x00\x00\x00\x20" + bytes([number]) * 32
    return "ssh-ed25519 " + base64.b64encode(wire).decode("ascii")


KEY = synthetic_key(1)


def test_only_distinct_unadorned_public_keys():
    assert enrollment([]) == ()
    assert enrollment([KEY, synthetic_key(2)]) == (KEY, synthetic_key(2))
    for value in (
        None,
        "",
        {"unexpected": True},
        [None],
        [""],
        ["ssh-ed25519 !!!!!"],
        ["ssh-ed25519 YQ=="],
        [KEY + " comment"],
        ["restrict " + KEY],
        [KEY + "\n" + KEY],
        [KEY, KEY],
        [synthetic_key(n) for n in range(65)],
    ):
        with pytest.raises(BindingRefused):
            enrollment(value)


def test_only_current_authentication_is_accepted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    evidence = tmp_path / "evidence"
    monkeypatch.setenv("SSH_USER_AUTH", str(evidence))
    evidence.write_text("publickey " + KEY + "\n")
    evidence.chmod(0o600)
    authenticated([KEY], os.getuid())
    for clients in ([], [synthetic_key(2)]):
        with pytest.raises(UnsupportedCommand):
            authenticated(clients, os.getuid())
    evidence.chmod(0o666)
    with pytest.raises(UnsupportedCommand):
        authenticated([KEY], os.getuid())
    evidence.chmod(0o600)
    for record in ("", "password\n", "publickey " + KEY + "\npassword\n"):
        evidence.write_text(record)
        with pytest.raises(UnsupportedCommand):
            authenticated([KEY], os.getuid())


@pytest.mark.parametrize("entry", ["ingress.py", "missing.py", "../other", "sub/./module.py"])
def test_incomplete_or_changed_login_cannot_be_published(entry: str):
    installed = distribution("domain-agent-server-ingress")
    manifest = installed.read_text("RECORD")
    assert manifest
    broken = f"domain_agent_server_ingress/{entry},sha256=changed,10\\n" + manifest
    original = installed.read_text

    def read(name: str) -> str | None:
        return broken if name == "RECORD" else original(name)

    with (
        patch("domain_agent_server.publication.distribution", return_value=installed),
        patch.object(installed, "read_text", side_effect=read),
        pytest.raises(BindingRefused),
    ):
        archive(Path("/opt/stock"), Path("/run/example/client.sock"), 123, 456, ())


def test_program_has_no_controller_or_dependency_tree(tmp_path: Path):
    package = Path("/opt/stock")
    endpoint = Path("/run/example/client.sock")
    data = archive(package, endpoint, 123, 456, (KEY,))
    assert data == archive(package, endpoint, 123, 456, (KEY,))
    with zipfile.ZipFile(io.BytesIO(data)) as program:
        prefix = f"domain_agent_server_ingress-{distribution('domain-agent-server-ingress').version}.dist-info/licenses"
        assert b"Nash Spence and contributors" in program.read(f"{prefix}/LICENSE")
        assert b"Codex Output Guard reference contributors" in program.read(
            f"{prefix}/LICENSE.guard"
        )
        assert set(program.namelist()) == {
            f"{prefix}/LICENSE",
            f"{prefix}/LICENSE.guard",
            "__main__.py",
            "client.json",
            "domain_agent_server_ingress/__init__.py",
            "domain_agent_server_ingress/py.typed",
            "domain_agent_server_ingress/ingress.py",
            "domain_agent_server_ingress/distribution.py",
            "domain_agent_server_ingress/client_commands.py",
        }
        assert json.loads(program.read("client.json")) == [
            str(package),
            str(endpoint),
            123,
            456,
            [KEY],
        ]
    path = tmp_path / PROGRAM
    path.write_bytes(data)
    for action in ("client", "keys", "not-supported"):
        proc = subprocess.run([sys.executable, "-IB", str(path), action], capture_output=True)
        assert proc.returncode == 126 and not proc.stdout and not proc.stderr


def test_publish_withdraw_lock_and_drift(tmp_path: Path):
    path = tmp_path / PROGRAM
    publication = Publication(path, os.getegid(), b"example")
    with publication.active():
        assert path.read_bytes() == b"example" and path.stat().st_mode & 0o777 == 0o640
        publication.verify()
        with pytest.raises(BlockingIOError), publication.active():
            pytest.fail("Concurrent publication")
        path.write_bytes(b"changed")
        with pytest.raises(BindingRefused):
            publication.verify()
    assert not path.exists()
    with pytest.raises(RuntimeError), publication.active():
        raise RuntimeError
    assert not path.exists()


def test_do_not_replace_aliased_paths_or_remove_other_files(tmp_path: Path):
    path = tmp_path / PROGRAM
    target = tmp_path / "other"
    target.write_bytes(b"other")
    target.chmod(0o640)
    publication = Publication(path, os.getegid(), b"example")
    for link in (path.symlink_to, path.hardlink_to):
        link(target)
        with pytest.raises(BindingRefused), publication.active():
            pytest.fail("Aliased output")
        path.unlink()
    with publication.active():
        target.replace(path)
    assert path.read_bytes() == b"other"


@pytest.mark.parametrize("notice", ["LICENSE", "LICENSE.guard"])
def test_login_must_keep_each_notice(notice: str):
    installed = distribution("domain-agent-server-ingress")
    manifest = installed.read_text("RECORD")
    assert manifest
    records = manifest.splitlines(keepends=True)
    removed = "".join(record for record in records if f"/licenses/{notice}," not in record)
    assert removed != manifest
    original = installed.read_text

    def read(name: str) -> str | None:
        return removed if name == "RECORD" else original(name)

    with (
        patch("domain_agent_server.publication.distribution", return_value=installed),
        patch.object(installed, "read_text", side_effect=read),
        pytest.raises(BindingRefused),
    ):
        archive(Path("/opt/stock"), Path("/run/example/client.sock"), 123, 456, ())
