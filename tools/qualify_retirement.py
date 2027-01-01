"""Exercise post-recovery deletion of exactly one synthetic assignment."""

from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from pathlib import Path

from domain_archive import Record, Tools

from domain_agent_server.assignments import Assignments
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import control
from domain_agent_server.stock import mapping
from domain_agent_server.uploads import UploadStore, claimed
from tools.qualify_threads import check, fixture_upload
from tools.thread_archive import Selection
from tools.thread_retirement import Recovery, RetirementRefused, absent, retire


async def exercise(
    package: Path,
    home: Path,
    work: Path,
    authorized: frozenset[str],
    own: Selection,
    other: Selection,
    rules: Redactor,
    tools: Tools,
    record: Record,
    reader: Callable[[Record], Recovery],
) -> None:
    # Only the disposable fixture supplies this local issuer. No live host grant is implied.
    check(authorized == frozenset((own.identity, other.identity)))
    grants = {own.identity, other.identity}
    evidence = reader(record)
    check(evidence.record == record)
    print("independent-recovery", flush=True)
    retained = authorized - {own.identity}

    async def run(proof: Recovery) -> None:
        await retire(
            home=home,
            package=package,
            authorized=retained,
            rules=rules,
            selection=own,
            limits=tools.limits,
            work=work,
            withdrawn=lambda item: item == own and item.identity not in grants,
            recovery=lambda _: proof,
        )

    async def blocked(proof: Recovery) -> None:
        try:
            await run(proof)
        except RetirementRefused:
            with closing(Assignments(home)) as store:
                own.check(store)
            check(len(list(claimed(home, own.thread, rules))) == 1)
            return
        raise RuntimeError

    await blocked(evidence)
    grants.remove(own.identity)
    await blocked(replace(evidence, inventory=bytes(32)))
    print("stale-proof-held", flush=True)
    await run(evidence)
    await run(evidence)
    with closing(Assignments(home)) as store:
        check(
            store.retirement(own.request, own.thread, own.identity, evidence.pin(own)) == "retired"
        )
        check(store.assigned_thread(own.identity) is None)
        other.check(store)
        check(not list(claimed(home, own.thread, rules)))
        check(len(list(claimed(home, other.thread, rules))) == 1)
        with closing(UploadStore(home, rules)) as uploads:
            fixture_upload(uploads, "draft", 2, write=False)
        async with control(package, home, lambda _: None) as stock:
            await absent(stock, own.thread)
            reply = await stock.call(
                "thread/read", {"threadId": other.thread, "includeTurns": True}
            )
            check(mapping(reply["thread"]).get("id") == other.thread)
    print("retirement-verified", flush=True)
