"""Compare exact spans and decisions with a whole-buffer brute force oracle."""

from itertools import pairwise
from random import Random

import pytest

from domain_agent_server.redactor import RedactionError, Redactor


def oracle(data: bytes, rules: list[bytes]) -> tuple[bytes, bytes]:
    flags = bytearray(len(data))
    for pos in range(len(data)):
        for rule in rules:
            if data.startswith(rule, pos):
                flags[pos : pos + len(rule)] = bytes([1]) * len(rule)
    return bytes(
        42 if flag else original for flag, original in zip(flags, data, strict=True)
    ), bytes(flags)


def compare(rules: list[bytes], data: bytes, boundaries: list[int]) -> None:
    stream = Redactor(rules).stream()
    records: list[tuple[bytes, bytes]] = []
    for left, right in pairwise(boundaries):
        records.append(stream.feed(data[left:right]))
        assert stream.pending <= max(map(len, rules)) - 1
    records.append(stream.finish())
    assert (b"".join(r[0] for r in records), b"".join(r[1] for r in records)) == oracle(
        data, rules
    )


def test_all_splits_and_overlaps():
    rules = [b"aba", b"bab", b"**", b"ab", b"abc", b"bc", b"aaaa", b"a*b"]
    data = b"aaabababa*a*b*abca\x00\xff*aba"
    for offset in range(len(data) + 1):
        compare(rules, data, [0, offset, len(data)])


def test_randomized_partitions():
    rng = Random(8149)
    for _ in range(200):
        rules = [
            bytes(rng.choices(b"abc*", k=rng.randint(1, 12))) for _ in range(rng.randint(1, 8))
        ]
        data = bytes(rng.choices(b"abc*", k=200))
        compare(rules, data, [0, *sorted(rng.sample(range(1, 200), 20)), 200])


def test_streams_are_independent_and_abort_never_releases_pending_input():
    rules = Redactor([b"SYNTHETIC"])
    first, second = rules.stream(), rules.stream()
    assert first.feed(b"xSYN") == (b"x", b"\0")
    assert first.feed(b"") == (b"", b"")
    assert second.feed(b"THETIC") == (b"THETIC", bytes(6))
    assert second.finish() == (b"", b"")
    first.abort()
    assert first.pending == 0
    for stream in first, second:
        with pytest.raises(RedactionError, match="STREAM_CLOSED"):
            stream.finish()
        with pytest.raises(RedactionError, match="STREAM_CLOSED"):
            stream.feed(b"more")


def test_large_pending_suffix_and_verified_eof():
    stream = Redactor([b"a" * 4095 + b"x"]).stream()
    data = b"a" * 250000
    output, _ = stream.feed(data)
    assert stream.pending == 4095
    assert output + stream.finish()[0] == data


@pytest.mark.parametrize(
    "invalid", [(b"",), (b"z" * 4097,), (b"z",) * 10001, (b"z" * 4096,) * 257]
)
def test_invalid_rule_has_fixed_error(invalid: tuple[bytes, ...]) -> None:
    with pytest.raises(RedactionError, match=r"^(LIMIT|INVALID_LITERAL)$"):
        Redactor(invalid)
