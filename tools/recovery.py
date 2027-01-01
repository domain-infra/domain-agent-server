"""Operate one controller through the same maintenance program used by the installation."""

import argparse
import base64
import hashlib
import re
import sys
from pathlib import Path
from typing import get_args

from domain_config.statements import check
from domain_devtools.administration import Revision, Target
from domain_recovery.maintenance import invoke, operate
from domain_recovery.operations import approved
from domain_recovery.process import Refused

from domain_agent_server_maintenance.activation import Category
from tools.administration import package

REFUSALS = tuple(
    f"Controller operation refused ({category})" for category in (*get_args(Category), "recovery")
)


def install(
    target: Target,
    archive: bytes,
    revision: str,
    path: Path,
    digest: str,
    identifier: str,
    settings_sha256: str,
) -> str:
    """Authorize one exact restore, independently of a prior inert inspection."""
    catalog = approved(path, digest)
    selected = catalog.select(identifier)
    check(
        selected.revision == revision and re.fullmatch("[0-9a-f]{64}", settings_sha256) is not None
    )
    reply = invoke(
        target,
        archive,
        ["install-reconciled", selected.identifier, settings_sha256],
        catalog.encode(),
        refusals=REFUSALS,
    )
    check(reply == selected.identifier.encode("ascii"))
    return selected.identifier


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("backup", "snapshots", "restore"):
        command = commands.add_parser(action, allow_abbrev=False)
        command.add_argument("--target", required=True)
        command.add_argument("--ssh-config", type=Path)
        command.add_argument("--wheel", required=True, type=Path)
        command.add_argument("--catalog", required=action != "snapshots", type=Path)
        if action == "backup":
            command.add_argument("--drain", action="store_true")
        if action == "restore":
            command.add_argument("--sha256", required=True)
            command.add_argument("--snapshot")
            command.add_argument(
                "--install-reconciled",
                metavar="SETTINGS_SHA256",
                help="Install this exact snapshot with approved replacement settings after fencing and reconciliation",
            )
    options = parser.parse_args()
    if (
        options.action == "restore"
        and options.install_reconciled is not None
        and not options.snapshot
    ):
        parser.error("Installing reconciled state requires an explicit snapshot")
    target = Target(options.target, options.ssh_config)
    revision = Revision.current()
    action = str(options.action)
    archive = base64.b64decode(package(revision, options.wheel)["maintenance"], validate=True)
    selected: str | None = getattr(options, "snapshot", None)
    if action == "restore" and options.install_reconciled is not None:
        installed = install(
            target,
            archive,
            revision.commit,
            options.catalog,
            options.sha256,
            options.snapshot,
            options.install_reconciled,
        )
        print("Installed inactive controller state", installed)
        return
    catalog = operate(
        target,
        archive,
        revision.commit,
        action,
        catalog=options.catalog,
        digest=getattr(options, "sha256", None),
        identifier=selected,
        drain=getattr(options, "drain", False),
        refusals=REFUSALS,
    )
    if action == "restore":
        print("Staged verified controller state", catalog.select(selected).identifier)
        return
    if action == "backup":
        print("Created snapshot", catalog.select().identifier)
    else:
        for entry in catalog.snapshots:
            print(entry.identifier, entry.created, entry.revision)
    print("Catalog SHA256", hashlib.sha256(catalog.encode()).hexdigest())


if __name__ == "__main__":
    try:
        main()
    except Refused as exc:
        sys.exit(str(exc))
    except Exception:
        sys.exit("Recovery operation unconfirmed. Inspect state and catalog before retrying.")
