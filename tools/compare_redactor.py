"""Verify streaming output against the independently recorded synthetic baseline."""

from hashlib import sha256
from random import Random

from domain_agent_server.redactor import Redactor

EXPECTED = "62d536d2930168739b47934cc0e0d363af401dae5aaae6164231e3021929bea2"


def compare() -> None:
    random = Random(162)
    evidence = sha256()
    count = 0
    for _ in range(300):
        rules = tuple(bytes(random.choices(b"ab*c", k=random.randrange(1, 18))) for _ in range(9))
        candidate = Redactor(rules).stream()
        for index in range(26):
            # Consume the same draw at EOF to preserve the reference sequence.
            chunk = bytes(random.choices(b"ab*c", k=random.randrange(0, 16)))
            output, flags = candidate.feed(chunk) if index < 25 else candidate.finish()
            for value in (output, flags):
                evidence.update(len(value).to_bytes(4, "big"))
                evidence.update(value)
            count += 1
    if evidence.hexdigest() != EXPECTED:
        raise ValueError("Synthetic redactor result changed")
    print(f"Verified {count} synthetic deliveries")


if __name__ == "__main__":
    compare()
