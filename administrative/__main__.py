# MIT License
#
# Copyright (c) 2026-2027 Nash Spence and contributors
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

"""The non-login app publisher can ask only its enrolled operational controller."""

import os
import socket
import stat
import sys
import time
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from threading import Thread

from domain_delegation import (
    LIMIT,
    REQUEST_LIMIT,
    Caller,
    Indeterminate,
    Invocation,
    Operation,
    Ticket,
    decode,
    encode,
    validate,
)
from domain_delegation.publisher import Service, publish
from domain_delegation.schema import Message, Refused, check, key, mapping, sequence
from domain_delegation.transport import Publisher, credentials, receive

ROOT = Path("/opt/domain-owners")


def current(service: Service) -> Publisher:
    """Exactly one active app route must match the assigned identity and generation."""
    entries = [entry for entry in service.enrollment.current().values() if service.matches(entry)]
    check(len(entries) == 1 and entries[0].route.resource == f"app-{service.owner.hex}")
    return entries[0]


def mount(service: Service) -> Path:
    return ROOT / str(service.owner)


@contextmanager
def controller(path: Path) -> Generator[socket.socket]:
    """Only the app user controls the host directory mounted read-only here."""
    check(path.parent.resolve(strict=True) == path.parent)
    for folder in (ROOT, path.parent):
        info = folder.lstat()
        check(stat.S_ISDIR(info.st_mode) and not info.st_mode & 0o022)
        check(bool(os.statvfs(folder).f_flag & os.ST_RDONLY))
    endpoint = path.lstat()
    check(stat.S_ISSOCK(endpoint.st_mode) and endpoint.st_nlink == 1)
    # The optional cross-host binding proxy is owned by the host. Only the
    # directly mounted controller may originate hosting requests.
    if path.name != "binding.sock":
        check(endpoint.st_uid == path.parent.lstat().st_uid)
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as peer:
        peer.settimeout(3)
        peer.connect(str(path))
        check(os.path.samestat(endpoint, path.lstat()))
        yield peer


def forward(service: Service, packet: Message) -> object:
    entry = current(service)
    check(all(packet.get(k) == v for k, v in entry.route.envelope().items()))
    wire = encode(packet, REQUEST_LIMIT)
    try:
        with controller(mount(service) / "binding.sock") as peer:
            check(current(service) == entry)
            check(peer.send(wire) == len(wire))
            result = validate(packet, peer.recv(LIMIT + 1))["result"]
            check(current(service) == entry)
            return result
    except (OSError, KeyError, ValueError, TypeError):
        raise Indeterminate from None


HOSTING_LIMIT = 2048


def serve_hosting(service: Service, path: Path, peer: socket.socket) -> None:
    """The controller provides public keys only. The System owns all issuance checks."""
    entry = current(service)
    hello = encode(entry.route.envelope(), HOSTING_LIMIT)
    check(peer.send(hello) == len(hello))
    # The sole idle connection blocks here. Delegated user operations run independently.
    peer.settimeout(None)
    raw = peer.recv(HOSTING_LIMIT + 1)
    query = decode(raw, HOSTING_LIMIT)
    check(query["action"] in ("reserve", "reopen", "retirement"))
    fields = {"version", "action", "thread"}
    if query["action"] == "retirement":
        fields.add("request")
    if query["action"] == "reserve":
        fields.update({"parent", "request", "login_key", "setup_key"})
    check(query.keys() == fields and type(query["version"]) is int and query["version"] == 1)
    check(current(service) == entry)
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as issuer:
        issuer.settimeout(10)
        issuer.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        issuer.connect(str(path))
        check(credentials(issuer)[1] == 0)
        check(issuer.send(raw) == len(raw))
        result = receive(issuer, HOSTING_LIMIT, server=False)
    check(current(service) == entry)
    peer.settimeout(2)
    check(peer.send(result) == len(result))


def hosting(service: Service) -> None:
    path = Path("/run/domain") / f"hosting-{os.geteuid()}.sock"
    while True:
        try:
            if not path.is_socket():
                time.sleep(5)
                continue
            with controller(mount(service) / "hosting.sock") as peer:
                serve_hosting(service, path, peer)
        except (OSError, ValueError, TypeError, KeyError):
            # Reconnect for a new operation. Never replay a previous packet.
            time.sleep(1)


class Threads:
    def __init__(self, service: Service):
        self.service = service

    def describe(self, caller: Caller) -> tuple[Operation, ...]:
        items = sequence(forward(self.service, caller.query()), 1)
        if not items:
            return ()
        (item,) = items
        offer = Operation(mapping(item))
        check(offer.operation == "check-thread-binding")
        return (offer,)

    def authorize(self, request: Invocation) -> bool:
        return request.consumer == request.ticket.caller.identity and not request.terms

    def request(self, request: Invocation) -> Message:
        check(self.authorize(request))
        ticket = request.ticket
        return mapping(
            forward(
                self.service,
                ticket.caller.request(ticket.identifier, request.offer, request.consumer, {}),
            )
        )

    def status(self, ticket: Ticket) -> Message:
        return mapping(forward(self.service, ticket.caller.query("status", ticket.identifier)))

    def cancel(self, ticket: Ticket) -> Message:
        # No pending or ongoing grant exists for this single synchronous check.
        raise Refused


if __name__ == "__main__":
    _, owner, generation = sys.argv
    service = Service(key(owner), key(generation))
    current(service)
    Thread(target=hosting, args=(service,), daemon=True).start()
    publish(Threads(service))
