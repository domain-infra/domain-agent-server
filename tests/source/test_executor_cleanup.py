"""Only an issued command unit and its current children can receive cleanup."""

import signal
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from domain_agent_server import executor_cleanup as cleanup
from domain_agent_server.binding import CommandService


@pytest.mark.parametrize(
    "name", ["", "codex-command-other.service", "../a.service", "*", "peer.service"]
)
def test_unowned_names_fail_before_query(name: str):
    with pytest.raises(ValueError):
        cleanup.finish(name)


@pytest.mark.parametrize("case", ["match", "moved", "missing-main", "wrong-unit", "gone", "root"])
def test_exact_membership_before_signal(monkeypatch: pytest.MonkeyPatch, case: str):
    service = CommandService()
    group = "/user.slice/app.slice/" + service.name
    metadata = group if case != "wrong-unit" else group + "-other"
    opened: list[int] = []
    sent: list[signal.Signals] = []

    def status(args: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        assert args[3] == service.name
        return subprocess.CompletedProcess(
            args, 0, stdout=f"MainPID=55\nControlGroup={metadata}\n"
        )

    def read(path: Path) -> str:
        if path == Path("/sys/fs/cgroup" + group + "/cgroup.procs"):
            return "56\n" if case == "missing-main" else "55\n56\n"
        assert path == Path("/proc/56/cgroup")
        return "0::/other" if case == "moved" else "0::" + group + "\n"

    def pin(pid: int) -> int:
        assert pid == 56
        if case == "gone":
            raise ProcessLookupError
        opened.append(pid)
        return 99

    def send(fd: int, sig: signal.Signals) -> None:
        assert fd == 99
        sent.append(sig)

    monkeypatch.setattr(
        cleanup,
        "os",
        SimpleNamespace(
            getuid=lambda: 0 if case == "root" else 1001, pidfd_open=pin, close=opened.append
        ),
    )
    monkeypatch.setattr(cleanup, "signal", SimpleNamespace(pidfd_send_signal=send))
    monkeypatch.setattr(cleanup.subprocess, "run", status)
    with monkeypatch.context() as files:
        files.setattr(Path, "read_text", read)
        if case in ("match", "gone"):
            assert cleanup.remaining(service.name, signal.SIGINT) == 1
        else:
            with pytest.raises(ValueError):
                cleanup.remaining(service.name, signal.SIGINT)
    assert opened == ([56, 99] if case in ("match", "moved") else [])
    assert sent == ([signal.SIGINT] if case == "match" else [])
