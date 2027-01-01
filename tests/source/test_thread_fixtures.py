"""The stock executor and the application share the reviewed thread fixture."""

import shlex
from pathlib import Path

import pytest

from tools.qualify_outcomes import DeadlineExchange
from tools.qualify_stock import THREADS, fixture_users
from tools.qualify_threads import Exchange, fixture_bytes


def test_isolated_bindings(tmp_path: Path):
    root = tmp_path / "clients"
    users = fixture_users(Path("/opt/stock"), root)
    assert len({account.uid for account in THREADS}) == len({user.identity for user in users}) == 3
    assert len({user.name for user in users}) == 3
    for account, user in zip(THREADS, users, strict=True):
        assert (user.identity, user.name) == (account.identity, account.name)
        assert user.credentials == root / account.identity
        assert user.home == Path("/home") / account.identity
        assert not user.lease_resources and not user.network_access and user.wake_binding is None


def test_draft_bytes_survive_account_replacement():
    item = Exchange(call="one", input_index=0)
    for account in THREADS[:2]:
        item.uid = account.uid
        item.identity = account.identity
        path = f"/run/domain-inputs/{item.identity}/{'a' * 32}/0"
        command = item.command({"input": f"## one.bin: {path}"})
        program = shlex.split(command)[3]
        compile(program, "<fixture>", "exec")
        assert repr(fixture_bytes(0)) in program
        assert repr(fixture_bytes(1)) not in program


def test_synthetic_provider_only_answers_a_current_contact_prompt():
    from tools.qualify_threads import verification_response

    ref = "10000000-0000-4000-8000-000000000010"
    prompt = "Contact verification. Reply only with Acknowledged " + ref
    target = {"role": "user", "content": [{"type": "input_text", "text": prompt}]}
    actual = verification_response({"input": [target]})
    assert actual and ("Acknowledged " + ref).encode() in actual
    assert (
        verification_response(
            {
                "input": [
                    target,
                    {"role": "user", "content": [{"type": "input_text", "text": "unrelated"}]},
                ]
            }
        )
        is None
    )
    assert (
        verification_response(
            {
                "input": [
                    {
                        "role": "user",
                        "content": [{"type": "input_text", "text": prompt + " extra"}],
                    }
                ]
            }
        )
        is None
    )


def test_deadline_fixture_uses_only_the_newest_user_input():
    exchange = DeadlineExchange()
    cutoff = {"role": "user", "content": "synthetic cutoff"}
    limit = {"role": "user", "content": "synthetic output limit"}
    assert b"reasoning_deadline_exceeded" in exchange.answer({"input": [limit, cutoff]})
    assert b"max_output_tokens" in exchange.answer({"input": [cutoff, limit]})
    with pytest.raises(RuntimeError):
        exchange.answer({"input": [cutoff, {"role": "user", "content": "unrecognized"}]})
    assert exchange.requests == 2
