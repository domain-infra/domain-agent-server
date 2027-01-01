from pathlib import Path

from domain_devtools.repository import check_repository


def test_administrative_source_contract():
    check_repository(
        Path(__file__).resolve().parents[2],
        "app",
        operations=("backup", "snapshots", "restore", "test/archive"),
    )
