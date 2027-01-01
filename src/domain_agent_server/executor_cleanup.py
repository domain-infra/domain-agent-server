"""Finish an interrupted executor's children. Run under the same unprivileged login."""

import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path


def remaining(unit: str, sig: signal.Signals) -> int:
    if not re.fullmatch(r"codex-command-[a-f0-9]{32}\.service", unit) or not os.getuid():
        raise ValueError
    status = subprocess.run(
        ["/usr/bin/systemctl", "--user", "show", unit, "-p", "MainPID", "-p", "ControlGroup"],
        check=True,
        capture_output=True,
        timeout=2,
        text=True,
    )
    fields = dict(line.split("=", 1) for line in status.stdout.splitlines())
    main = int(fields["MainPID"])
    group = fields["ControlGroup"]
    if (
        main <= 1
        or not group.startswith("/")
        or not group.endswith("/" + unit)
        or ".." in Path(group).parts
    ):
        raise ValueError
    members = Path("/sys/fs/cgroup" + group) / "cgroup.procs"
    pids = {int(pid) for pid in members.read_text().splitlines()}
    if main not in pids or 0 in pids or 1 in pids:
        raise ValueError
    targets = pids - {main}
    for pid in targets:
        try:
            fd = os.pidfd_open(pid)
            try:
                # A PID read from cgroup.procs can have exited and been reused.
                if Path(f"/proc/{pid}/cgroup").read_text().strip() != "0::" + group:
                    raise ValueError
                signal.pidfd_send_signal(fd, sig)
            finally:
                os.close(fd)
        except (FileNotFoundError, ProcessLookupError):
            continue
    return len(targets)


def finish(unit: str) -> None:
    if remaining(unit, signal.SIGINT):
        time.sleep(0.3)
        remaining(unit, signal.SIGKILL)


if __name__ == "__main__":
    finish(sys.argv[1])
