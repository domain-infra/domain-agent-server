"""Only the assigned home, app-owned policy and approved output may cross the adapter."""

from pathlib import Path
from typing import cast

import pytest

from domain_agent_server.environment import admit, command_policy, notice, replay
from domain_agent_server.execution import Closed, Exited, Guard, Incomplete, Output
from domain_agent_server.redactor import Redactor
from domain_agent_server.stock import Message, ProtocolError, mapping, notification

HOME = Path("/home/fixture")


def incoming() -> Message:
    return {
        **command_policy(HOME, "process", ["/bin/sh", "-c", "true"], tty=False),
        "enforceManagedNetwork": False,
        "managedNetwork": None,
        "env": {"UNTRUSTED": "sentinel"},
        "envPolicy": {"set": {"HOME": "/elsewhere"}},
    }


def test_no_stock_client_environment_or_root_override():
    params = incoming()
    approved = admit(HOME, params)
    assert approved["env"] == {}
    assert mapping(approved["envPolicy"])["set"] == {"HOME": str(HOME)}
    assert "sentinel" not in str(approved)
    assert "elsewhere" not in str(approved)
    sandbox = mapping(params["sandbox"])
    for field in ("cwd", "workspaceRoots", "permissions"):
        with pytest.raises(ProtocolError):
            admit(HOME, {**params, "sandbox": {**sandbox, field: None}})


@pytest.mark.parametrize(
    "change",
    [
        {"processId": ""},
        {"processId": "a" * 129},
        {"argv": []},
        {"argv": ["/bin/bash", False]},
        {"argv": ["/usr/bin/other"]},
        {"argv": ["/bin/sh", "bad\x00arg"]},
        {"arg0": "wrapper"},
        {"cwd": "file:///home/peer"},
        {"sandbox": None},
        {"pipeStdin": True, "tty": True},
        {"pipeStdin": 1},
        {"enforceManagedNetwork": True},
        {"managedNetwork": {}},
        {"tty": 1},
    ],
)
def test_unsupported_launches_are_refused(change: Message):
    with pytest.raises(ProtocolError):
        admit(HOME, {**incoming(), **change})


def test_network_requires_matching_stock_request_and_deployment():
    request = incoming()
    with pytest.raises(ProtocolError):
        admit(HOME, request, network_access=True)
    permissions = mapping(mapping(request["sandbox"])["permissions"])
    permissions["network"] = "enabled"
    with pytest.raises(ProtocolError):
        admit(HOME, request)
    granted = admit(HOME, request, network_access=True)
    policy = mapping(mapping(granted["sandbox"])["permissions"])
    assert policy["network"] == "enabled"
    assert all(
        mapping(item)["access"] == "read"
        for item in cast(list[object], mapping(policy["file_system"])["entries"])
    )
    permissions["network"] = "other"
    with pytest.raises(ProtocolError):
        admit(HOME, request, network_access=True)


def test_only_the_active_queue_can_be_written():
    queue = Path("/home/.wakes/00000000-0000-4000-8000-000000000001/queue")
    params = incoming()
    with pytest.raises(ProtocolError):
        admit(HOME, params, wake_queue=queue)
    file_system = mapping(mapping(mapping(params["sandbox"])["permissions"])["file_system"])
    allowed = {"path": {"type": "path", "path": queue.as_uri()}, "access": "write"}
    file_system["entries"] = [
        allowed,
        {"path": {"type": "path", "path": "file:///"}, "access": "write"},
    ]

    def writes(approved: Message) -> list[Message]:
        fs = mapping(mapping(mapping(approved["sandbox"])["permissions"])["file_system"])
        return [
            mapping(item)
            for item in cast(list[object], fs["entries"])
            if mapping(item)["access"] == "write"
        ]

    assert writes(admit(HOME, params, wake_queue=queue)) == [allowed]
    assert not writes(admit(HOME, params))
    with pytest.raises(ProtocolError):
        admit(HOME, params, wake_queue=queue.parent / "other")


def test_no_raw_replay_or_premature_flush():
    guard = Guard(Redactor([b"abc"]), lambda _: None, tty=False)
    assert not guard.accept(Output(1, "stdout", b"ab"))
    assert replay(guard, {})["chunks"] == []
    assert not guard.accept(Exited(2, 7, False))
    assert replay(guard, {"maxBytes": 0})["exited"] is False
    ready = guard.accept(Output(3, "stdout", b"c"))
    assert ready == (Output(1, "stdout", b"**"), Exited(2, 7, False), Output(3, "stdout", b"*"))
    for event in (*ready, *guard.accept(Closed(4))):
        assert notification(notice("process", event), "process") == event
    result = replay(guard, {"afterSeq": 1})
    assert result["chunks"] == [{"seq": 3, "stream": "stdout", "chunk": "Kg=="}]
    assert result["exitCode"] == 7 and result["closed"] is True
    guard.abort()
    with pytest.raises(Incomplete):
        replay(guard, {})


@pytest.mark.parametrize(
    "params", [{"afterSeq": False}, {"afterSeq": -1}, {"maxBytes": "1"}, {"maxBytes": -1}]
)
def test_invalid_replay_rejected(params: Message):
    with pytest.raises(ProtocolError):
        replay(Guard(Redactor([]), lambda _: None, tty=False), params)
