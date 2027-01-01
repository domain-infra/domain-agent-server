import os
from pathlib import Path

import pytest

from domain_agent_server_ingress.distribution import InvalidPackage, executable, fingerprint


def fake_package(tmp_path: Path) -> Path:
    for name in ("bin", "codex-path", "codex-resources"):
        (tmp_path / name).mkdir()
    (tmp_path / "codex-package.json").write_text("{}")
    (tmp_path / "bin/codex").write_text("synthetic")
    helper = tmp_path / "codex-resources/bwrap"
    helper.write_text("fixture")
    helper.chmod(0o755)
    return helper


def test_package_covers_bundled_helpers_and_modes(tmp_path: Path):
    helper = fake_package(tmp_path)
    baseline = fingerprint(tmp_path)
    helper.chmod(0o644)
    assert fingerprint(tmp_path) != baseline
    helper.chmod(0o755)
    assert fingerprint(tmp_path) == baseline
    helper.write_text("changed")
    assert fingerprint(tmp_path) != baseline
    with pytest.raises(InvalidPackage):
        executable(tmp_path)


def test_symlinks_are_not_package_files(tmp_path: Path):
    helper = fake_package(tmp_path)
    helper.unlink()
    os.symlink("../bin/codex", helper)
    with pytest.raises(InvalidPackage):
        fingerprint(tmp_path)
