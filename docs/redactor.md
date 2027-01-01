# Streaming redactor

The matcher derives from the Codex Output Guard reference implementation.
Preserve the original [MIT notice](../LICENSE.guard). The stream delays ambiguous
suffixes until a match can be decided. Literal matching does not detect
transformed or re-encoded inputs. Abort a failed transport without emitting
pending bytes.

## Reproduce the comparison

Run `mise run test:redactor` on the pinned Python release. Seed 162 generates
300 synthetic streams with 25 chunks and one final delivery per stream.
Each delivery contributes the output and its masking decisions in that order.
Prefix each byte sequence with its length as a four-byte big-endian integer.
The test checks the SHA-256 digest recorded when two independent reference
matchers agreed on all 7,800 deliveries. It needs no external Git history.

The [source tests](../tests/source/test_redactor.py) also compare the full
output and decision flags with an independent brute-force oracle. Investigate
any difference before changing the baseline. A new implementation cannot
serve as its own reference.
