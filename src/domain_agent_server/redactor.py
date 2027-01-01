"""Exact, byte-preserving streaming redaction for guarded process output."""

from collections import deque
from collections.abc import Iterable

_MAX_RULES = 10_000
_MAX_RULE_LENGTH = 4096
_MAX_TOTAL = 1 << 20
_MAX_NODES = 1 << 17
_MAX_POSITION = (1 << 64) - 1


class RedactionError(ValueError):
    """Content-free error category."""


class Redactor:
    """Compiled Aho-Corasick rules shared by independent output streams."""

    def __init__(self, rules: Iterable[object]):
        self._edges: list[dict[int, int]] = [{}]
        self._failure = [0]
        self._match = [0]
        self._pending = [0]
        depth = [0]
        total = 0
        for count, rule in enumerate(rules, 1):
            if not isinstance(rule, bytes) or not 1 <= len(rule) <= _MAX_RULE_LENGTH:
                raise RedactionError("INVALID_LITERAL")
            total += len(rule)
            if total > _MAX_TOTAL or count > _MAX_RULES:
                raise RedactionError("LIMIT")
            node = 0
            for byte in rule:
                if byte not in self._edges[node]:
                    child = len(self._edges)
                    if child >= _MAX_NODES:
                        raise RedactionError("LIMIT")
                    self._edges[node][byte] = child
                    self._edges.append({})
                    self._failure.append(0)
                    self._match.append(0)
                    self._pending.append(0)
                    depth.append(depth[node] + 1)
                node = self._edges[node][byte]
            self._match[node] = len(rule)
        queue = deque(self._edges[0].values())
        while queue:
            node = queue.popleft()
            parent = self._failure[node]
            self._match[node] = max(self._match[node], self._match[parent])
            self._pending[node] = depth[node] if self._edges[node] else self._pending[parent]
            for byte, child in self._edges[node].items():
                self._failure[child] = self._advance(parent, byte)
                queue.append(child)

    def _advance(self, node: int, byte: int) -> int:
        while node and byte not in self._edges[node]:
            node = self._failure[node]
        return self._edges[node].get(byte, 0)

    def transition(self, node: int, byte: int) -> tuple[int, int, int]:
        """Advance the stream and report completed and potential match lengths."""
        node = self._advance(node, byte)
        return node, self._match[node], self._pending[node]

    def stream(self) -> "OutputStream":
        return OutputStream(self)


class OutputStream:
    """Keep only unresolved bytes and the union of complete covered intervals."""

    def __init__(self, rules: Redactor):
        self._rules = rules
        self._node = 0
        self._closed = False
        self._raw: deque[int] = deque()
        self._covered: deque[tuple[int, int]] = deque()
        self._accepted = 0
        self._committed = 0

    @property
    def pending(self) -> int:
        return len(self._raw)

    def _require_open(self) -> None:
        if self._closed:
            raise RedactionError("STREAM_CLOSED")

    def _emit(self, stop: int, data: bytearray, decisions: bytearray) -> None:
        while self._committed < stop:
            while self._covered and self._covered[0][1] <= self._committed:
                self._covered.popleft()
            masked = bool(self._covered and self._covered[0][0] <= self._committed)
            byte = self._raw.popleft()
            data.append(42 if masked else byte)
            decisions.append(masked)
            self._committed += 1

    def feed(self, chunk: object) -> tuple[bytes, bytes]:
        """Return committed output and one literal-match flag per committed byte."""
        self._require_open()
        if not isinstance(chunk, bytes):
            raise RedactionError("INVALID_BYTES")
        if len(chunk) > _MAX_POSITION - self._accepted:
            raise RedactionError("LIMIT")
        output = bytearray()
        decisions = bytearray()
        for byte in chunk:
            self._node, length, pending = self._rules.transition(self._node, byte)
            self._raw.append(byte)
            self._accepted += 1
            if length:
                start = max(self._committed, self._accepted - length)
                while self._covered and self._covered[-1][1] >= start:
                    start = min(start, self._covered.pop()[0])
                self._covered.append((start, self._accepted))
            self._emit(self._accepted - pending, output, decisions)
        return bytes(output), bytes(decisions)

    def finish(self) -> tuple[bytes, bytes]:
        """Flush a verified EOF, including an unmatched trailing prefix."""
        self._require_open()
        output = bytearray()
        decisions = bytearray()
        self._emit(self._accepted, output, decisions)
        self.abort()
        return bytes(output), bytes(decisions)

    def abort(self) -> None:
        """Discard unresolved data. Never convert a disconnect into EOF."""
        self._closed = True
        self._node = 0
        self._raw.clear()
        self._covered.clear()
