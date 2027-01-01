"""Pin the complete Linux package with its executable modes and bundled helpers."""

import hashlib
import json
import stat
from pathlib import Path

VERSION = "0.177.4"
TREE = "314cc2e21ca1a22dcf12f64602ac980525f29dc43bc766f54b92590857b8daee"
_ROOTS = ("bin", "codex-path", "codex-resources", "codex-package.json")


class InvalidPackage(ValueError):
    """Reject incomplete, writable or unexpected package inputs."""


def fingerprint(root: Path) -> str:
    entries: dict[str, dict[str, int | str]] = {}
    for name in _ROOTS:
        path = root / name
        for child in (path, *path.rglob("*")):
            info = child.lstat()
            if stat.S_ISDIR(info.st_mode):
                continue
            if not stat.S_ISREG(info.st_mode):
                raise InvalidPackage
            with child.open("rb") as data:
                digest = hashlib.file_digest(data, "sha256").hexdigest()
            entries[child.relative_to(root).as_posix()] = {
                "mode": stat.S_IMODE(info.st_mode),
                "sha256": digest,
            }
    canonical = json.dumps(entries, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(canonical).hexdigest()


def executable(root: Path) -> Path:
    """Select a host-protected installation once at service startup."""
    if not root.is_absolute() or root.resolve(strict=True) != root:
        raise InvalidPackage
    for item in (*root.parents, root, *root.rglob("*")):
        info = item.lstat()
        if info.st_uid or info.st_mode & 0o022 or stat.S_ISLNK(info.st_mode):
            raise InvalidPackage
    if fingerprint(root) != TREE:
        raise InvalidPackage
    return root / "bin" / "codex"
