"""Private controller configuration for one client authority and its domain users."""

import base64
import hashlib
import json
import os
import stat
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from domain_agent_server.binding import BindingRefused, DomainUser, bindings
from domain_agent_server.installation import Installation
from domain_agent_server.login import Login
from domain_agent_server.provisioning import Profile
from domain_agent_server.publication import Publication, enrollment
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import check_home, policy_for
from domain_agent_server.stock import fields, mapping


def _file(path: Path) -> bytes:
    info = path.lstat()
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_mode & 0o077
        or info.st_nlink != 1
        or not 0 < info.st_size <= 2**21
    ):
        raise BindingRefused
    return path.read_bytes()


def _check_stock(data: bytes) -> None:
    """Reject configured MCP transports before stock can start or contact them."""
    try:
        config = mapping(tomllib.loads(data.decode("utf-8")))
        profiles = mapping(config.get("profiles", {}))
        for table in (config, *(mapping(p) for p in profiles.values())):
            if table.get("mcp_servers", {}) != {}:
                raise BindingRefused
    except (ValueError, RecursionError):
        raise BindingRefused from None


def _write(path: Path, data: bytes) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        tmp = Path(handle.name)
        try:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def _text(value: object) -> str:
    if not isinstance(value, str) or not value or not value.isprintable():
        raise BindingRefused
    return value


def _number(value: object) -> int:
    if type(value) is not int or value < 0:
        raise BindingRefused
    return value


def _array(value: object) -> list[object]:
    if not isinstance(value, list) or not value:
        raise BindingRefused
    return cast(list[object], value)


def _login(value: object) -> Login:
    config = mapping(value)
    if set(config) != {"resource", "client", "operations"}:
        raise BindingRefused
    try:
        return Login(
            _text(config["resource"]),
            _text(config["client"]),
            tuple(
                (_text(name), _text(purpose))
                for name, purpose in mapping(config["operations"]).items()
            ),
        )
    except ValueError:
        raise BindingRefused from None


def _profile(value: object, package: Path) -> Profile:
    row = mapping(value)
    if row.keys() - {"host", "port", "hostKey", "networkAccess", "leaseResources", "sshLease"}:
        raise BindingRefused
    network = row.get("networkAccess", False)
    if type(network) is not bool:
        raise BindingRefused
    return Profile(
        _text(row.get("host")),
        _number(row.get("port")),
        _text(row.get("hostKey")),
        package,
        network,
        tuple(_text(name) for name in _array(row["leaseResources"]))
        if "leaseResources" in row
        else (),
        _login(row["sshLease"]) if "sshLease" in row else None,
    )


def _user(value: object, package: Path) -> DomainUser:
    row = mapping(value)
    if row.keys() - {
        "identity",
        "name",
        "host",
        "port",
        "credentials",
        "wakeBinding",
        "contactBinding",
        "networkAccess",
        "leaseResources",
        "sshLease",
    }:
        raise BindingRefused
    network = row.get("networkAccess", False)
    if type(network) is not bool:
        raise BindingRefused
    user = DomainUser(
        _text(row.get("identity")),
        _text(row.get("name")),
        _text(row.get("host")),
        _number(row.get("port")),
        Path(_text(row.get("credentials"))),
        package,
        network,
        _text(row["wakeBinding"]) if "wakeBinding" in row else None,
        tuple(_text(name) for name in _array(row["leaseResources"]))
        if "leaseResources" in row
        else (),
        _login(row["sshLease"]) if "sshLease" in row else None,
        contact_binding=_text(row.get("contactBinding")),
    )
    user.verify_credentials()
    return user


@dataclass(frozen=True, repr=False)
class Settings:
    home: Path
    package: Path
    endpoint: Path
    login: int
    keys: tuple[str, ...]
    users: tuple[DomainUser, ...]
    rules: Redactor
    daily_limit: int
    _digest: bytes
    installation: Installation
    usage_buckets: tuple[tuple[str, str], ...] = ()
    hosting: Profile | None = None

    @classmethod
    def read(cls, home: Path) -> "Settings":
        for path in (home, home / ".codex"):
            info = path.lstat()
            if (
                path.resolve(strict=True) != path
                or info.st_uid != os.geteuid()
                or info.st_mode != stat.S_IFDIR | 0o700
            ):
                raise BindingRefused
        source = _file(home / "controller.json")
        literals = _file(home / "literals.json")
        stock = _file(home / ".codex" / "config.toml")
        _check_stock(stock)
        config = mapping(json.loads(source, object_pairs_hook=fields))
        if (
            config.keys()
            - {
                "version",
                "package",
                "socket",
                "loginUid",
                "installation",
                "clientKeys",
                "users",
                "hosting",
                "dailyWakeLimit",
                "usageBuckets",
            }
            or _number(config.get("version")) != 2
        ):
            raise BindingRefused
        try:
            installation = Installation.parse(config.get("installation"))
        except ValueError:
            raise BindingRefused from None
        if installation.publisher in (os.geteuid(), config.get("loginUid")) or (
            installation.inspector is not None
            and installation.inspector in (os.geteuid(), config.get("loginUid"))
        ):
            raise BindingRefused
        raw: object = config.get("usageBuckets", {})
        try:
            meters = mapping(raw)
        except ValueError:
            raise BindingRefused from None
        buckets = tuple((_text(model), _text(bucket)) for model, bucket in meters.items())
        if any(k.strip() != k or v.strip() != v for k, v in buckets):
            raise BindingRefused
        package = Path(_text(config.get("package")))
        endpoint = Path(_text(config.get("socket")))
        login = _number(config.get("loginUid"))
        if (
            not endpoint.is_absolute()
            or ".." in endpoint.parts
            or not 0 < login < 2**32 - 1
            or login == os.geteuid()
        ):
            raise BindingRefused
        if ("users" in config) == ("hosting" in config):
            raise BindingRefused
        profile = _profile(config["hosting"], package) if "hosting" in config else None
        users = (
            ()
            if profile
            else tuple(
                bindings(_user(row, package) for row in _array(config.get("users"))).values()
            )
        )
        rules = Redactor(
            base64.b64decode(_text(v), validate=True) for v in _array(json.loads(literals))
        )
        digest = hashlib.sha256()
        for raw in (source, literals, stock):
            digest.update(hashlib.sha256(raw).digest())
        return cls(
            home,
            package,
            endpoint,
            login,
            enrollment(config.get("clientKeys")),
            users,
            rules,
            _number(config.get("dailyWakeLimit", 48)),
            digest.digest(),
            installation,
            buckets,
            profile,
        )

    def publication(self) -> Publication:
        return Publication.for_login(self.package, self.endpoint, self.login, self.keys)

    def prepare(self) -> None:
        """Called only during explicit deployment under the exclusive controller lock."""
        _write(self.home / ".codex" / "environments.toml", policy_for())
        _write(self.home / "controller.sha256", self._digest)

    def verify(self) -> None:
        if _file(self.home / "controller.sha256") != self._digest:
            raise BindingRefused
        check_home(self.home)
