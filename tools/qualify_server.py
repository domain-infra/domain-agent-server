"""Exercise the private stock control channel with no provider or account material."""

import argparse
import asyncio
import os
import tempfile
from pathlib import Path

from domain_agent_server.server import Refused, catalog, control
from domain_agent_server.stock import Message


async def exercise(package: Path) -> None:
    def notice(message: Message) -> None:
        if message.get("method") == "configWarning":
            params = str(message.get("params")).lower()
            if "use the bundled bubblewrap" not in params:
                raise RuntimeError("Unexpected config warning")

    with tempfile.TemporaryDirectory(dir=Path.home()) as root:
        home = Path(root)
        state = home / ".codex"
        state.mkdir(mode=0o700)
        (state / "environments.toml").write_bytes(b"include_local = false\n")
        (state / "config.toml").write_text(
            "[analytics]\nenabled=false\n[feedback]\nenabled=false\n"
        )
        before = None
        for turn in range(2):
            async with control(package, home, notice) as app:
                visible = await catalog(app)
                complete = await catalog(app, hidden=True)
                if (
                    not visible
                    or not complete
                    or visible != await catalog(app, page_size=4)
                    or complete != await catalog(app, hidden=True, page_size=4)
                    or not {m["id"] for m in visible} <= {m["id"] for m in complete}
                ):
                    raise RuntimeError("Stock catalog mismatch")
                if before is not None and before != (visible, complete):
                    raise RuntimeError("Stock catalog changed on restart")
                before = visible, complete
                try:
                    await app.call(
                        "command/exec", {"command": ["/usr/bin/true"], "timeoutMs": 1000}
                    )
                except Refused as refusal:
                    if refusal.code != -32603 or not refusal.no_local:
                        raise RuntimeError("Inconclusive local policy") from None
                else:
                    raise RuntimeError("Local executor accessible")
                print(
                    "start",
                    turn + 1,
                    "visible",
                    len(visible),
                    "including hidden",
                    len(complete),
                    "local execution refused",
                )
        print("stock restart and catalog verified")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", required=True, type=Path)
    parser.add_argument("--disposable", required=True, action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        asyncio.run(exercise(args.package))
    except Exception:
        raise SystemExit("Server qualification failed") from None


if __name__ == "__main__":
    main()
