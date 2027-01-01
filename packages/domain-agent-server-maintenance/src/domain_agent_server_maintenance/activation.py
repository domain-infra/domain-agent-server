"""Run as the Codex app user. Read private inputs only on the target."""

import base64
import fcntl
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Literal, get_args

USER_RUN = Path("/run/user")
SERVICE = "domain-agent-server.service"
UNIT = Path(".config/systemd/user") / SERVICE
ROOT = Path(".local/lib/domain-agent-server")
HOME = Path(".local/share/domain-agent-server")
Category = Literal[
    "account",
    "user manager",
    "release",
    "inputs",
    "concurrent operation",
    "active controller",
    "foreign unit",
    "runtime",
    "state",
    "activation",
    "operation",
]


class Refusal(Exception):
    def __init__(self, category: Category):
        if category not in get_args(Category):
            raise ValueError
        super().__init__(category)


def require(condition: bool, category: Category) -> None:
    if not condition:
        raise Refusal(category)


def systemctl(*args: str) -> str:
    proc = subprocess.run(
        ["/usr/bin/systemctl", "--user", *args],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=150,
    )
    require(proc.returncode == 0, "user manager")
    return proc.stdout.decode().strip()


def property_value(key: str) -> str:
    return systemctl("show", SERVICE, "-p", key, "--value")


def stop_for_replacement() -> None:
    """Scope the maintenance request to the outgoing service, including on caller loss."""
    generation = property_value("InvocationID")
    require(bool(re.fullmatch("[a-f0-9]{32}", generation)), "active controller")
    run = USER_RUN / str(os.geteuid())
    private(run)
    marker = run / f"domain-agent-server-replace-{generation}"
    marker.mkdir(mode=0o700)
    try:
        require(property_value("InvocationID") == generation, "active controller")
        systemctl("stop", SERVICE)
        require(
            property_value("ActiveState") == "inactive" and property_value("MainPID") == "0",
            "active controller",
        )
    finally:
        marker.rmdir()


def private(path: Path) -> None:
    info = path.lstat()
    require(
        path.resolve(strict=True) == path.absolute()
        and info.st_uid == os.geteuid()
        and info.st_mode == stat.S_IFDIR | 0o700,
        "account",
    )


def verify(path: Path, contents: bytes) -> None:
    info = path.lstat()
    require(
        info.st_uid == os.geteuid()
        and info.st_mode == stat.S_IFREG | 0o600
        and info.st_nlink == 1
        and path.resolve(strict=True) == path.absolute()
        and info.st_size == len(contents)
        and path.read_bytes() == contents,
        "release",
    )


def publish(path: Path, contents: bytes) -> None:
    require(path.parent.resolve(strict=True) == path.parent.absolute(), "release")
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        tmp = Path(stream.name)
        try:
            stream.write(contents)
            stream.flush()
            os.fsync(stream.fileno())
            tmp.replace(path)
        finally:
            tmp.unlink(missing_ok=True)
    verify(path, contents)


def controller(archive: Path, action: str, *args: str, home: Path = HOME) -> bool:
    result = subprocess.run(
        [
            "/usr/bin/python3",
            "-IB",
            str(archive.absolute()),
            action,
            "--home",
            str(home.absolute()),
            *args,
        ],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=40,
    )
    return result.returncode == 0


@contextmanager
def administration() -> Generator[None]:
    ROOT.mkdir(parents=True, exist_ok=True, mode=0o700)
    private(ROOT)
    fd = os.open(ROOT / ".lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        require(
            info.st_uid == os.geteuid()
            and info.st_mode == stat.S_IFREG | 0o600
            and info.st_nlink == 1,
            "account",
        )
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Refusal("concurrent operation") from None
        yield
    finally:
        os.close(fd)


class Release:
    def __init__(
        self,
        revision: str,
        archive: str,
        digest: str,
        unit: str,
        maintenance: str,
        *,
        expected: str | None = None,
    ):
        require(bool(re.fullmatch("[0-9a-f]{40}", revision)), "release")
        self.profile = ("--installation-sha256", expected) if expected is not None else ()
        self.archive = base64.b64decode(archive, validate=True)
        require(
            0 < len(self.archive) <= 4 * 1024 * 1024
            and hashlib.sha256(self.archive).hexdigest() == digest,
            "release",
        )
        self.path = ROOT / (revision + ".pyz")
        self.companion = ROOT / (revision + "-maintenance.pyz")
        self.maintenance = base64.b64decode(maintenance, validate=True)
        require(0 < len(self.maintenance) <= 8 * 1024 * 1024, "release")
        require(unit.count("@REVISION@") == 1, "release")
        self.service = unit.replace("@REVISION@", revision).encode()

    def preflight(self) -> None:
        require(
            sys.version_info >= (3, 12)
            and os.geteuid() > 0
            and os.getuid() == os.geteuid()
            and Path.cwd() == Path.home(),
            "account",
        )
        private(HOME)
        require(systemctl("is-system-running") == "running", "user manager")
        run = USER_RUN / str(os.geteuid())
        private(run)
        with tempfile.TemporaryDirectory(dir=run) as tmp:
            probe = Path(tmp) / "controller.pyz"
            probe.write_bytes(self.archive)
            require(controller(probe, "check", *self.profile), "inputs")
        for path, data in ((self.path, self.archive), (self.companion, self.maintenance)):
            if os.path.lexists(path):
                verify(path, data)

    def healthy(self) -> bool:
        if property_value("ActiveState") != "active":
            return False
        pid = property_value("MainPID")
        return (
            pid.isdecimal()
            and int(pid) > 1
            and property_value("FragmentPath") == str(UNIT.absolute())
            and property_value("NeedDaemonReload") == "no"
            and property_value("UnitFileState") == "enabled"
            and controller(self.path, "health", "--pid", pid, *self.profile)
            and property_value("MainPID") == pid
        )

    def live(self) -> None:
        private(ROOT)
        verify(self.path, self.archive)
        verify(self.companion, self.maintenance)
        verify(UNIT, self.service)
        require(self.healthy(), "runtime")

    def deploy(self, replace: bool) -> str:
        with administration():
            self.preflight()
            UNIT.parent.mkdir(parents=True, exist_ok=True)
            active = property_value("ActiveState")
            require(active in ("active", "inactive", "failed"), "active controller")
            fragment = property_value("FragmentPath")
            require(not fragment or fragment == str(UNIT.absolute()), "foreign unit")
            if UNIT.exists() or UNIT.is_symlink():
                require(
                    UNIT.is_file()
                    and not UNIT.is_symlink()
                    and UNIT.read_bytes().startswith(b"# Managed by Domain Agent Server\n"),
                    "foreign unit",
                )
            else:
                require(not fragment and active == "inactive", "foreign unit")
            if active == "active":
                if UNIT.read_bytes() == self.service and self.path.is_file() and self.healthy():
                    self.live()
                    return "unchanged"
                require(replace, "active controller")
            for path, data in ((self.path, self.archive), (self.companion, self.maintenance)):
                if not os.path.lexists(path):
                    publish(path, data)
                verify(path, data)
            if active == "active":
                stop_for_replacement()
            require(controller(self.path, "prepare", *self.profile), "inputs")
            publish(UNIT, self.service)
            systemctl("daemon-reload")
            systemctl("enable", "--now", SERVICE)
            for _ in range(30):
                if self.healthy():
                    self.live()
                    return "activated"
                if property_value("ActiveState") == "failed":
                    break
                time.sleep(1)
            raise Refusal("activation")


def main() -> None:
    os.umask(0o077)
    os.chdir(Path.home())
    request = json.load(sys.stdin)
    expected = request.get("installation")
    require(type(expected) is str and bool(re.fullmatch("[a-f0-9]{64}", expected)), "inputs")
    release = Release(**request["release"], expected=expected)
    match request["action"]:
        case "preflight":
            release.preflight()
            print("ready")
        case "live":
            release.live()
            print("healthy")
        case "deploy":
            print(release.deploy(request.get("replace") is True))
        case _:
            raise Refusal("operation")


if __name__ == "__main__":
    try:
        main()
    except Refusal as error:
        raise SystemExit(f"Controller operation refused ({error})") from None
    except Exception:
        raise SystemExit("Controller operation refused (runtime)") from None
