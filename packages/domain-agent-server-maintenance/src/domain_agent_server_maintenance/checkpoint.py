"""Short, user-manager-owned checkpoint of one installed controller generation."""

import json
import os
import re
import shutil
import stat
import subprocess
from pathlib import Path

from domain_config import table, text
from domain_recovery.operations import protected
from domain_recovery.restic import private_folder

from domain_agent_server_maintenance.activation import HOME, SERVICE, Release, require, systemctl

SCRATCH = Path(".local/share/domain-agent-server-recovery/scratch")


def instance(state: str) -> str:
    properties = systemctl("show", SERVICE, "-p", "InvocationID,MainPID,ActiveState,FreezerState")
    values = dict(line.split("=", 1) for line in properties.splitlines())
    invocation = values["InvocationID"]
    require(
        re.fullmatch("[0-9a-f]{32}", invocation) is not None
        and int(values["MainPID"]) > 1
        and values["ActiveState"] == "active"
        and values["FreezerState"] == state,
        "active controller",
    )
    return invocation


def slot(folder: Path) -> str:
    """Bind the copy to this operation's private, initially empty directory."""
    scratch = SCRATCH.absolute()
    private_folder(scratch)
    require(folder.parent == scratch, "state")
    private_folder(folder)
    info = folder.stat()
    return f"{info.st_dev}:{info.st_ino}"


def check_entry(path: Path, device: int) -> None:
    info = path.lstat()
    require(
        info.st_uid == os.geteuid()
        and info.st_dev == device
        and not info.st_mode & 0o7022
        and not path.is_mount()
        and (stat.S_ISDIR(info.st_mode) or (stat.S_ISREG(info.st_mode) and info.st_nlink == 1)),
        "state",
    )


def check_launchers(folder: Path, home: Path, device: int) -> None:
    """Recognize only the pinned stock binary's disposable argv[0] dispatch links."""
    private_folder(folder)
    links = {"apply_patch", "applypatch", "codex-linux-sandbox"}
    require({entry.name for entry in folder.iterdir()} == links | {".lock"}, "state")
    lock = folder / ".lock"
    check_entry(lock, device)
    require(lock.stat().st_mode == stat.S_IFREG | 0o600 and lock.stat().st_size == 0, "state")
    config = table(json.loads(protected(home / "controller.json", 2**21)))
    binary = Path(text(config["package"])) / "bin/codex"
    require(binary.is_absolute(), "inputs")
    for name in links:
        path = folder / name
        require(
            path.is_symlink()
            and path.lstat().st_uid == os.geteuid()
            and os.readlink(path) == str(binary),
            "state",
        )


def capture(invocation: str, name: str, stamp: str) -> None:
    """Run inside the bounded helper. No database checks or remote I/O while frozen."""
    folder = SCRATCH.absolute() / name
    require(slot(folder) == stamp and not any(folder.iterdir()), "state")
    home = HOME.absolute()
    private_folder(home)
    device = home.stat().st_dev

    def inspect(directory: str, names: list[str]) -> set[str]:
        parent = Path(directory)
        transient: set[str] = set()
        for child in names:
            path = parent / child
            check_entry(path, device)
            if parent == home / ".codex/tmp/arg0-linux" and re.fullmatch(
                "codex-[a-zA-Z0-9]+", child
            ):
                check_launchers(path, home, device)
                transient.add(child)
        return transient

    require(instance("frozen") == invocation, "active controller")
    shutil.copytree(str(home), folder / "controller", symlinks=True, ignore=inspect)
    require(instance("frozen") == invocation, "active controller")
    require(slot(folder) == stamp, "state")


def take(release: Release, destination: Path) -> None:
    """Only the manager controls freeze and thaw, even if the SSH caller disappears."""
    folder = destination.parent
    stamp = slot(folder)
    require(destination.name == "controller" and not any(folder.iterdir()), "state")
    release.live()
    original = instance("running")
    try:
        result = subprocess.run(
            [
                "/usr/bin/systemd-run",
                "--user",
                "--quiet",
                "--wait",
                "--collect",
                "--unit=domain-agent-server-checkpoint.service",
                "--property=TimeoutStartSec=5s",
                "--property=RuntimeMaxSec=10s",
                "--property=TimeoutStopSec=5s",
                "--property=KillMode=control-group",
                "--property=StandardOutput=null",
                "--property=StandardError=null",
                f"--property=ExecStartPre=/usr/bin/systemctl --user freeze {SERVICE}",
                f"--property=ExecStopPost=/usr/bin/systemctl --user thaw {SERVICE}",
                "/usr/bin/python3",
                "-ISB",
                str(release.companion.absolute()),
                "capture",
                original,
                folder.name,
                stamp,
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=35,
        )
        require(result.returncode == 0, "state")
    finally:
        require(instance("running") == original, "active controller")
        release.live()
    require(slot(folder) == stamp, "state")
