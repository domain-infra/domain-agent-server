"""Reconcile the enrolled controller and publisher from one committed revision."""

import argparse
import base64
import hashlib
import subprocess
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal, get_args

from domain_devtools.administration import Revision, Target
from domain_devtools.components import Component
from domain_devtools.placement import Action, Publisher, Report, Scope, reconcile

from domain_agent_server.installation import Installation
from domain_agent_server_maintenance.activation import Category
from tools.binding_health import verify_binding_route
from tools.runtime import controller, maintenance_program

PLACEMENTS = (
    Component(
        "operational",
        (
            "deploy",
            "src",
            "packages/domain-agent-server-ingress",
            "packages/domain-agent-server-maintenance",
        ),
    ),
    Component(
        "administrative",
        (
            "administrative",
            "packages/domain-agent-server-administration",
            "src/domain_agent_server/delegation.py",
            "src/domain_agent_server/installation.py",
        ),
    ),
)


@dataclass(frozen=True)
class DeploymentResult:
    components: Report
    binding: Literal["verified", "unverified", "excluded"]

    @property
    def success(self) -> bool:
        return self.components.success and self.binding != "unverified"

    def summary(self) -> str:
        result = self.components.summary()
        return result + " binding=unverified" if self.binding == "unverified" else result


def package(revision: Revision, wheel: Path) -> dict[str, str]:
    with TemporaryDirectory() as folder:
        archive = controller(revision, wheel, Path(folder).resolve())
    release = {
        "revision": revision.commit,
        "archive": base64.b64encode(archive).decode("ascii"),
        "digest": hashlib.sha256(archive).hexdigest(),
        "unit": revision.read("deploy/domain-agent-server.service"),
    }
    return {
        **release,
        "maintenance": base64.b64encode(maintenance_program(revision, release)).decode("ascii"),
    }


@dataclass(frozen=True)
class Deployment:
    installation: Installation
    target: Target | None
    wheel: Path | None
    system: Target | None
    component: Scope = "all"
    previous: str | None = None
    replace: bool = False

    def __post_init__(self) -> None:
        if self.component not in get_args(Scope.__value__):
            raise ValueError("Invalid component")
        if self.component != "administrative" and (self.target is None or self.wheel is None):
            raise ValueError("Supply --target and --wheel")
        if self.component != "operational" and self.system is None:
            raise ValueError("Supply --system")
        if (self.component == "operational" and self.previous is not None) or (
            self.component == "administrative" and self.replace
        ):
            raise ValueError("Replacement outside selected component")

    def controller(self, revision: Revision, action: Action) -> str:
        if self.target is None or self.wheel is None:
            raise ValueError
        allowed = {
            "preflight": {"ready"},
            "deploy": {"activated", "unchanged"},
            "live": {"healthy"},
        }
        return self.target.invoke(
            revision,
            "packages/domain-agent-server-maintenance/src/domain_agent_server_maintenance/activation.py",
            {
                "installation": self.installation.digest,
                "release": package(revision, self.wheel),
                "action": action,
                "replace": self.replace and action == "deploy",
            },
            success=allowed[action],
            refusals={f"Controller operation refused ({c})": str(c) for c in get_args(Category)},
        )

    def publisher(self, revision: Revision, action: Action) -> str:
        if self.system is None:
            raise ValueError
        route = self.installation.route
        return Publisher(self.system, route.owner, route.generation, self.previous).operate(
            revision, action
        )

    def run(self, action: Action) -> DeploymentResult:
        report = reconcile(
            Revision.current(),
            action,
            operational=self.controller,
            administrative=self.publisher,
            scope=self.component,
        )
        if (
            not report.success
            or action == "preflight"
            or self.component != "all"
            or not self.installation.binding_enabled
        ):
            return DeploymentResult(report, "excluded")
        if self.system is None:
            raise ValueError("Missing System target")
        try:
            verify_binding_route(self.system, self.installation)
        except (
            OSError,
            subprocess.SubprocessError,
            KeyError,
            ValueError,
            TypeError,
            RecursionError,
        ):
            return DeploymentResult(report, "unverified")
        return DeploymentResult(report, "verified")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--component", choices=get_args(Scope.__value__), default="all")
    parser.add_argument(
        "--installation", type=Path, required=True, help="Reviewed installation JSON"
    )
    parser.add_argument("--target", help="SSH alias for the controller user")
    parser.add_argument("--ssh-config", type=Path, help="Controller SSH configuration")
    parser.add_argument("--wheel", type=Path, help="Locked websockets pure Python wheel")
    parser.add_argument("--system", help="SSH alias for the enrolled System deployer")
    parser.add_argument("--system-config", type=Path, help="System SSH configuration")
    parser.add_argument("--previous-publisher", help="Reviewed previous publisher SHA-256")
    parser.add_argument(
        "--replace", action="store_true", help="Drain and replace an active controller"
    )
    args = parser.parse_args()
    try:
        deployment = Deployment(
            Installation.read(args.installation),
            Target(args.target, args.ssh_config) if args.target else None,
            args.wheel,
            Target(args.system, args.system_config) if args.system else None,
            args.component,
            args.previous_publisher,
            args.replace,
        )
    except ValueError as error:
        parser.error(str(error))
    report = deployment.run("deploy")
    print(report.summary())
    if not report.success:
        raise SystemExit(1)


if __name__ == "__main__":
    try:
        main()
    except RuntimeError as error:
        raise SystemExit(str(error)) from None
    except Exception:
        raise SystemExit("Deployment refused") from None
