"""The controller recognizes one enrolled observer and accepts no command arguments."""

import os
import re
import socket
import stat
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from domain_delegation import REQUEST_LIMIT, encode
from domain_delegation.schema import Message, check
from domain_delegation.transport import credentials, receive

ACTION = "verify-controller"


@dataclass(frozen=True, slots=True)
class Controller:
    endpoint: Path
    uid: int
    installation: str

    def __post_init__(self) -> None:
        check(self.endpoint.is_absolute() and self.endpoint.name == "binding.sock")
        check(type(self.uid) is int and 0 < self.uid < 2**32 - 1 and self.uid != 65534)
        check(re.fullmatch("[0-9a-f]{64}", self.installation) is not None)

    def verify(self) -> None:
        """Return only after the expected controller verifies its runtime on this connection."""
        check(self.endpoint.resolve(strict=True) == self.endpoint)
        folder = self.endpoint.parent.lstat()
        check(folder.st_uid == self.uid and not folder.st_mode & 0o022)
        inode = self.endpoint.lstat()
        check(stat.S_ISSOCK(inode.st_mode) and inode.st_uid == self.uid and inode.st_nlink == 1)
        request: Message = {
            "version": 1,
            "action": ACTION,
            "installation": self.installation,
            "challenge": str(uuid4()),
        }
        wire = encode(request, REQUEST_LIMIT)
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as peer:
            peer.settimeout(3)
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
            peer.connect(str(self.endpoint))
            check(credentials(peer)[1] == self.uid)
            check(peer.send(wire) == len(wire))
            check(receive(peer, REQUEST_LIMIT, server=False) == encode(request | {"ready": True}))
            check(os.path.samestat(inode, self.endpoint.lstat()))
