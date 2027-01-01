from pathlib import Path

import pytest
from domain_devtools.administration import Target

from domain_agent_server.installation import Installation
from tools.administration import Deployment


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup("Controller")
    group.addoption("--installation", type=Path, help="Reviewed installation JSON")
    group.addoption("--target", help="SSH alias for the controller app user")
    group.addoption("--ssh-config", type=Path, help="Optional OpenSSH config")
    group.addoption("--wheel", type=Path, help="Locked websockets pure Python wheel")

    group.addoption("--system", help="SSH alias for the enrolled System deployer")
    group.addoption("--system-config", type=Path, help="System SSH configuration")
    group.addoption("--component", choices=("all", "operational", "administrative"), default="all")
    group.addoption("--previous-publisher", help="Reviewed previous publisher SHA-256")


@pytest.fixture(scope="session")
def deployment(pytestconfig: pytest.Config) -> Deployment:
    get = pytestconfig.getoption
    target = get("target")
    system = get("system")
    try:
        profile = get("installation")
        if not isinstance(profile, Path):
            raise ValueError("Supply --installation")
        return Deployment(
            Installation.read(profile),
            Target(target, get("ssh_config")) if target else None,
            get("wheel"),
            Target(system, get("system_config")) if system else None,
            get("component") or "all",
            get("previous_publisher"),
        )
    except ValueError as error:
        raise pytest.UsageError(str(error)) from None
