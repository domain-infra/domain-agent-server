"""One-shot stock creations and independent System reservations. Synthetic peers only."""

import asyncio
import os
import time
from collections.abc import Callable
from contextlib import asynccontextmanager, closing
from dataclasses import replace
from pathlib import Path
from uuid import UUID, uuid5

import pytest
from domain_delegation import Indeterminate

from domain_agent_server import approval_wakes, contact, controller, hosting, wakes
from domain_agent_server.assignments import Assignments
from domain_agent_server.binding import BindingRefused, DomainUser, WakeCommand
from domain_agent_server.models import Choice
from domain_agent_server.native import Client
from domain_agent_server.provisioning import Profile, Provisioner
from domain_agent_server.redactor import Redactor
from domain_agent_server.server import Channel
from domain_agent_server.settings import Settings
from domain_agent_server.stock import Message, ProtocolError, mapping
from domain_agent_server.threads import Threads
from domain_agent_server.turns import Intent
from domain_agent_server.uploads import UploadStore
from tests.source.hosting_peer import listener, publisher
from tests.source.test_publication import synthetic_key
from tests.source.test_settings import configuration, private
from tests.source.test_threads import Writer, channel, history, models, reply, uid, user
from tools.synthetic import SITE

PROFILE = Profile("system", 22022, synthetic_key(1), Path("/opt/stock"))


class System(hosting.Issuer):
    def __init__(self) -> None:
        self.orders: dict[str, tuple[str, str | None, str, str]] = {}
        self.users: dict[str, hosting.Reservation] = {}
        self.challenges: dict[str, str] = {}
        self.calls = 0
        self.losses = 0
        self.refusal: Exception | None = None
        self.verified: list[str] = []
        self.verifications = 0
        self.interrupt = ""

        self.retirement: bool | Exception = False
        self.queries: list[str] = []

    async def wait_for_peer(self, stop: asyncio.Event) -> bool:
        return not stop.is_set()

    async def retired(self, request: str, thread: str, identity: str, binding: str) -> bool:
        self.queries.append(request)
        assert self.orders[request][0] == thread
        assert (identity, binding) == (self.users[thread].identity, self.users[thread].binding)
        if isinstance(self.retirement, Exception):
            raise self.retirement
        return self.retirement

    async def reserve(
        self, *, request: str, thread: str, parent: str | None, setup_key: str, login_key: str
    ) -> hosting.Reservation:
        self.calls += 1
        if self.refusal:
            raise self.refusal
        assert setup_key != login_key
        order = (thread, parent, setup_key, login_key)
        if request in self.orders:
            assert self.orders[request] == order
        else:
            assert thread not in self.users
            self.orders[request] = order
            n = len(self.orders)
            self.users[thread] = hosting.Reservation(
                thread, uid(n), f"leased{n}", uid(100 + n), int(time.time()) + 300
            )
        if self.losses:
            self.losses -= 1
            raise Indeterminate
        return self.users[thread]

    async def reopen(self, thread: str) -> hosting.Reservation:
        return self.users[thread]

    async def enroll(
        self,
        who: DomainUser,
        control: Channel,
        thread: str,
        choice: Choice,
        record: Callable[[str, str], None],
    ) -> str:
        self.verifications += 1
        entry = self.users[thread]
        assert (entry.identity, entry.binding) == (who.identity, who.contact_binding)
        if self.interrupt == "turn":
            raise BindingRefused
        challenge = uid(200 + self.verifications)
        record(challenge, uid(300 + self.verifications))
        self.challenges[thread] = challenge
        self.users[thread] = replace(entry, setup_until=None)
        if self.interrupt == "ack":
            raise BindingRefused
        return challenge

    async def status(self, who: DomainUser, thread: str) -> str:
        return self.challenges[thread]


@pytest.fixture
def system(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> System:
    tmp_path.chmod(0o700)
    owner = System()

    async def verify(self: DomainUser, *, fresh: bool = False) -> None:
        self.verify_credentials()
        if fresh:
            owner.verified.append(self.identity)

    async def no_static(user: DomainUser) -> None:
        raise AssertionError

    monkeypatch.setattr(contact, "available", no_static)
    monkeypatch.setattr(contact, "enroll", owner.enroll)
    monkeypatch.setattr(contact, "verified", owner.status)
    monkeypatch.setattr(DomainUser, "verify", verify)
    return owner


def test_concurrent_duplicate_fork_and_reopen(system: System, tmp_path: Path):
    async def run():
        service = Provisioner(PROFILE, system)
        writer = Writer()
        system.losses = 1
        with closing(Assignments(tmp_path)) as db:
            ch = channel([reply(1, 51), reply(2, 52)], writer)
            app = Threads(ch, models, db, [], provisioner=service)
            view = app.users()
            parent, again = await asyncio.gather(
                app.create(request=uid(21)), app.create(request=uid(21))
            )
            assert parent == again == uid(51)
            assert db.lookup(parent) == uid(1)
            child = await app.start(parent=parent)
            assert mapping(child["thread"])["id"] == uid(52)
            assert db.lookup(uid(52)) == uid(2)
            assert [u.identity for u in view] == [uid(1), uid(2)]
            grants = {u.identity: u.wake_binding for u in view}
            assert len(set(grants.values())) == 2 and None not in grants.values()
            assert system.calls == 3 and system.verifications == 2
            assert [c["method"] for c in writer.calls] == ["thread/start", "thread/fork"]
            assert mapping(writer.calls[0]["params"])["environments"] == []
            assert mapping(writer.calls[1]["params"])["threadId"] == parent
            first, second = system.orders.values()
            assert second[1] == parent and first[1] is None
            assert len(set(first[2:] + second[2:])) == 4
            assert not db.creations.outstanding()
            with pytest.raises(BindingRefused):
                Threads(ch, models, db, [user(1)], provisioner=service)
        system.users[parent] = replace(system.users[parent], login="renamed")
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([reply(1, 51)], writer), models, db, [], provisioner=service)
            await app.reconcile()
            assert {u.name for u in app.users()} == {"renamed", "leased2"}
            assert await app.create(request=uid(21)) == parent
            await app.resume(parent)
            assert writer.calls[-1]["method"] == "thread/resume"
            assert len(writer.calls) == 3 and system.calls == 3 and system.verifications == 2
            assert sorted(system.verified) == [uid(1), uid(2)]
            assert {u.identity: u.wake_binding for u in app.users()} == grants

    asyncio.run(run())


@pytest.mark.parametrize("loss", ["stock", "publisher", "turn", "ack", "capacity", "rejected"])
def test_only_retry_authenticated_scope_after_restart(system: System, tmp_path: Path, loss: str):
    async def run():
        service = Provisioner(PROFILE, system)
        writer = Writer()
        system.losses = 2 if loss == "publisher" else 0
        if loss == "capacity":
            system.refusal = hosting.AtCapacity()
        if loss == "rejected":
            system.refusal = hosting.Rejected()
        system.interrupt = loss
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([] if loss == "stock" else [reply(1, 51)], writer),
                models,
                db,
                [],
                provisioner=service,
            )
            with pytest.raises(ProtocolError if loss == "stock" else BindingRefused):
                await app.create(request=uid(21))
            with pytest.raises(BindingRefused):
                db.lookup(uid(51))
            assert db.creations.outstanding() == ([uid(21)] if loss == "publisher" else [])
        if loss in ("stock", "capacity"):
            assert not (tmp_path / "hosted" / uid(21)).exists()
        system.refusal = None
        system.interrupt = ""
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([reply(1, 51)] if loss == "publisher" else [], writer),
                models,
                db,
                [],
                provisioner=service,
            )
            await app.reconcile()
            if loss in ("publisher", "ack"):
                assert await app.create(request=uid(21)) == uid(51)
                assert db.lookup(uid(51)) == uid(1)
                assert system.verifications == 1
            else:
                with pytest.raises(BindingRefused):
                    await app.create(request=uid(21))
                assert not list(app.users())
                assert system.verifications == int(loss == "turn")
            assert [c["method"] for c in writer.calls] == ["thread/start"] + (
                ["thread/resume"] if loss == "publisher" else []
            )
            assert system.calls == (3 if loss == "publisher" else int(loss != "stock"))

    asyncio.run(run())


@pytest.mark.parametrize(
    "change",
    ["host", "binding", "challenge", "identity", "setup", "missing", "permissions", "swapped"],
)
def test_restart_isolates_changed_proof(system: System, tmp_path: Path, change: str):
    async def run():
        service = Provisioner(PROFILE, system)
        writer = Writer()
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([reply(1, 51), reply(2, 52)], writer), models, db, [], provisioner=service
            )
            thread = await app.create(request=uid(21))
            peer = await app.create(request=uid(22))
        first = tmp_path / "hosted" / uid(21)
        assert first.stat().st_mode & 0o777 == 0o700
        assert {p.name for p in first.iterdir()} == {"identity", "contact", "known_hosts"}
        assert all(p.stat().st_mode & 0o777 == 0o600 for p in first.iterdir())
        if change == "host":
            (first / "known_hosts").write_bytes(b"other")
        elif change == "challenge":
            system.challenges[thread] = uid(405)
        elif change == "setup":
            system.users[thread] = replace(
                system.users[thread], setup_until=int(time.time()) + 120
            )
        elif change == "missing":
            (first / "identity").unlink()
        elif change == "permissions":
            (first / "contact").chmod(0o640)
        elif change == "swapped":
            os.replace(first / "contact", first / "swap")
            os.replace(first / "identity", first / "contact")
            os.replace(first / "swap", first / "identity")
        elif change == "binding":
            system.users[thread] = replace(system.users[thread], binding=uid(408))
        else:
            system.users[thread] = replace(system.users[thread], identity=uid(409))
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([], writer), models, db, [], provisioner=service)
            await app.reconcile()
            assert [u.identity for u in app.users()] == [db.lookup(peer)]
            with pytest.raises(BindingRefused):
                await app.resume(thread)
            assert len(writer.calls) == 2 and system.calls == 2

    asyncio.run(run())


def test_controller_serves_catalog_and_drains_without_a_publisher(
    system: System, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def run():
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([reply(1, 51)], Writer()),
                models,
                db,
                [],
                provisioner=Provisioner(PROFILE, system),
            )
            thread = await app.create(request=uid(21))

        rules = Redactor([b"fixture-rule"])
        settings = Settings(
            tmp_path,
            PROFILE.package,
            tmp_path / "socket",
            1001,
            (),
            (),
            rules,
            48,
            bytes(32),
            installation=SITE,
            hosting=PROFILE,
        )
        stop = asyncio.Event()
        with (
            closing(Assignments(tmp_path)) as db,
            closing(UploadStore(tmp_path, rules)) as uploads,
            listener() as (issuer, _),
        ):
            sent = Writer()
            stock = channel([], sent)
            app = Threads(
                stock, models, db, [], uploads=uploads, provisioner=Provisioner(PROFILE, issuer)
            )
            client = Client({}, models, uploads, app)
            opened = asyncio.Event()

            @asynccontextmanager
            async def accept(path: Path, login: int, connection: Client):
                assert path == settings.endpoint and login == settings.login
                assert connection.request("model/list", {})["data"]
                with pytest.raises(BindingRefused):
                    await app.resume(thread)
                opened.set()
                stop.set()
                yield

            monkeypatch.setattr(controller, "listen", accept)
            await asyncio.wait_for(controller.supervise(settings, client, stock, app, stop), 5)
            assert opened.is_set() and not sent.calls and not list(app.users())

    asyncio.run(run())


def test_late_publisher_recovers_only_verified_threads(system: System, tmp_path: Path):
    async def run():
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([reply(i, 50 + i) for i in range(1, 6)], Writer()),
                models,
                db,
                [],
                provisioner=Provisioner(PROFILE, system),
            )
            for i in range(1, 6):
                await app.create(request=uid(20 + i))
            lost, denied, changed, held, finished = db.creations.recoverable()
            system.challenges[changed.thread] = uid(409)
            for row in (held, finished):
                intent = Intent(row.thread, row.identity, models.default, "interactive")
                assert db.reserve_turn(intent)
                db.accept_turn(intent, uid(72 if row == held else 71))
                if row == held:
                    db.turns.effect(intent)
            receipt = db.turns.latest(finished.thread)
            assert receipt
            report = history(receipt.intent)

        with closing(Assignments(tmp_path)) as db, listener() as (issuer, path):
            sent = Writer()
            app = Threads(
                channel([{"id": 1, "result": {"data": [report]}}], sent),
                models,
                db,
                [],
                provisioner=Provisioner(PROFILE, issuer),
            )
            stop = asyncio.Event()
            offline = asyncio.create_task(app.reconcile(stop))
            await asyncio.sleep(0)
            assert not offline.done() and not list(app.users())
            with pytest.raises(BindingRefused):
                await app.resume(held.thread)
            stop.set()
            await asyncio.wait_for(offline, 1)
            assert not sent.calls and len(db.turns.pending()) == 2

            async with asyncio.timeout(12):
                recovery = asyncio.create_task(app.reconcile(asyncio.Event()))
                for step, row in enumerate((lost, denied, changed, held, finished, lost)):
                    result: Message | None = {
                        "version": 1,
                        "thread": row.thread,
                        "identity": row.identity,
                        "binding": row.binding,
                        "login": system.users[row.thread].login,
                        "setup_until": None,
                    }
                    if row == denied:
                        result = {"version": 1, "error": "refused"}
                    if step == 0:
                        result = None
                    query = await publisher(path, result)
                    assert query == {"version": 1, "action": "reopen", "thread": row.thread}
                await recovery
            assert {u.identity for u in app.users()} == {
                lost.identity,
                held.identity,
                finished.identity,
            }
            for row in (denied, changed):
                with pytest.raises(BindingRefused):
                    await app.resume(row.thread)
            assert [call["method"] for call in sent.calls] == ["thread/turns/list"]
            settled = db.turns.latest(finished.thread)
            assert settled and settled.state == "completed"
            [unresolved] = db.turns.pending()
            assert unresolved.intent.thread == held.thread and unresolved.effects
            assert system.calls == system.verifications == 5

    asyncio.run(run())


def test_recovery_never_sweeps_new_work(
    system: System, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def run():
        opening, ready = asyncio.Event(), asyncio.Event()

        async def delayed(stop: asyncio.Event) -> bool:
            opening.set()
            await ready.wait()
            return not stop.is_set()

        monkeypatch.setattr(system, "wait_for_peer", delayed)
        provisioner = Provisioner(PROFILE, system)
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([reply(1, 51)], Writer()), models, db, [], provisioner=provisioner
            )
            first = await app.create(request=uid(21))

        with closing(Assignments(tmp_path)) as db:
            sent = Writer()
            app = Threads(
                channel([reply(1, 52), reply(2, 53)], sent),
                models,
                db,
                [],
                provisioner=provisioner,
            )
            async with asyncio.timeout(4):
                job = asyncio.create_task(app.reconcile(asyncio.Event()))
                await opening.wait()
                with pytest.raises(BindingRefused):
                    await app.resume(first)
                current = await app.create(request=uid(22))
                intent = Intent(current, uid(2), models.default, "interactive")
                assert db.reserve_turn(intent)
                db.accept_turn(intent, uid(71))
                system.losses = 2
                with pytest.raises(BindingRefused):
                    await app.create(request=uid(23))
                ready.set()
                await job
            assert {u.identity for u in app.users()} == {uid(1), uid(2)}
            assert db.creations.outstanding() == [uid(23)]
            assert db.turns.pending()[0].intent == intent
            assert system.calls == 4 and system.verifications == 2
            assert [call["method"] for call in sent.calls] == ["thread/start", "thread/start"]

    asyncio.run(run())


def test_transaction_does_not_consume_an_unrelated_identity(tmp_path: Path):
    tmp_path.chmod(0o700)
    with closing(Assignments(tmp_path)) as db:
        book = db.creations
        book.begin(uid(21), None, models.default)
        with pytest.raises(BindingRefused):
            db.submit(uid(21), uid(1), None)
        first = book.issued(uid(21), uid(51), bytes(32))
        book.accept(first, uid(1), uid(101))
        book.begin(uid(22), None, models.default)
        with pytest.raises(BindingRefused):
            book.issued(uid(22), uid(51), b"z" * 32)
        second = book.issued(uid(22), uid(52), b"z" * 32)
        for order, identity, binding in (
            (second, uid(1), uid(102)),
            (second, uid(2), uid(101)),
            (replace(second, thread=uid(53)), uid(2), uid(102)),
        ):
            with pytest.raises(BindingRefused):
                book.accept(order, identity, binding)
        assert db.available([uid(2)]) == uid(2)
        book.accept(second, uid(2), uid(102))
        assert not book.outstanding()
        with pytest.raises(BindingRefused):
            book.accept(second, uid(3), uid(103))


def test_creation_has_no_configured_account_or_client_selected_login(tmp_path: Path):
    tmp_path.chmod(0o700)
    (tmp_path / ".codex").mkdir(mode=0o700)
    config = tmp_path / ".codex" / "config.toml"
    config.write_text("offline=true")
    config.chmod(0o600)
    private(tmp_path / "literals.json", ["dGVzdA=="])
    data = configuration(
        tmp_path, hosting={"host": "system", "port": 22022, "hostKey": synthetic_key(1)}
    )
    path = tmp_path / "controller.json"
    private(path, data)
    with pytest.raises(BindingRefused):
        Settings.read(tmp_path)
    del data["users"]
    private(path, data)
    settings = Settings.read(tmp_path)
    assert not settings.users and settings.hosting == replace(
        PROFILE, package=Path("/opt/fixture")
    )
    settings.prepare()
    settings.verify()
    for change in (
        {"name": "chosen"},
        {"credentials": "/keys"},
        {"hostKey": synthetic_key(1) + " option"},
        {"networkAccess": 1},
        {"sshLease": {"bad": "field"}},
        {"port": 0},
    ):
        private(path, dict(data, hosting={**mapping(data["hosting"]), **change}))
        with pytest.raises(BindingRefused):
            Settings.read(tmp_path)


def test_watchers_follow_new_accounts_without_a_restart(
    system: System, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def run():
        seen: set[str] = set()
        ready = asyncio.Event()
        stop = asyncio.Event()

        async def poll(who: DomainUser) -> approval_wakes.Poll:
            seen.add(who.identity)
            return approval_wakes.Poll((), False)

        async def query(who: DomainUser, command: WakeCommand) -> None:
            assert who.identity in seen and command == WakeCommand("next")
            thread = next(key for key, row in system.users.items() if row.identity == who.identity)
            assert who.wake_binding == str(
                uuid5(UUID(who.contact_binding), "wake/" + system.challenges[thread])
            )
            ready.set()

        monkeypatch.setattr(wakes, "query", query)
        monkeypatch.setattr(approval_wakes, "poll", poll)
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([reply(1, 51), reply(2, 52)], Writer()),
                models,
                db,
                [],
                provisioner=Provisioner(PROFILE, system),
            )
            watcher = asyncio.create_task(app.watch_wakes(stop, lambda _thread, _status: None))
            try:
                await asyncio.sleep(0)
                await app.start()
                await asyncio.wait_for(ready.wait(), 3)
                assert seen == {uid(1)}
                ready.clear()
                await app.start()
                await asyncio.wait_for(ready.wait(), 3)
                assert seen == {uid(1), uid(2)}
            finally:
                stop.set()
                await asyncio.wait_for(watcher, 3)

    asyncio.run(run())


def test_do_not_retry_changed_inputs_after_a_lost_reply(system: System, tmp_path: Path):
    async def run():
        service = Provisioner(PROFILE, system)
        writer = Writer()
        system.losses = 2
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([reply(1, 51), reply(2, 51)], writer), models, db, [], provisioner=service
            )
            with pytest.raises(BindingRefused):
                await app.create(request=uid(21))
            with pytest.raises(BindingRefused):
                await app.create(request=uid(21), model="future-model")
            assert len(writer.calls) == 1
            folder = tmp_path / "hosted" / uid(21)
            (folder / "contact").unlink()
            (folder / "contact").symlink_to(folder / "identity")
            with pytest.raises(BindingRefused):
                await app.create(request=uid(21))
            assert system.calls == 2
            assert db.creations.outstanding() == [uid(21)]

    asyncio.run(run())


def test_only_witnessed_contact_can_recover_live_watcher(system: System, tmp_path: Path):
    async def run():
        system.interrupt = "ack"
        sent = Writer()
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([reply(1, 51)], sent),
                models,
                db,
                [],
                provisioner=Provisioner(PROFILE, system),
            )
            with pytest.raises(BindingRefused):
                await app.create(request=uid(21))
            assert not list(app.users())
            system.retirement = True
            await app.maintain_setups(asyncio.Event())
            assert system.queries == []
            assert await app.create(request=uid(21)) == uid(51)
            (one,) = app.users()
            assert one.wake_binding == str(
                uuid5(UUID(one.contact_binding), "wake/" + system.challenges[uid(51)])
            )
            assert (
                system.verified == [one.identity]
                and len(sent.calls) == system.verifications == system.calls == 1
            )

    asyncio.run(run())


def test_unwitnessed_setup_needs_positive_retirement_and_original_keys(
    system: System, tmp_path: Path
):
    async def run():
        service = Provisioner(PROFILE, system)
        writer = Writer()
        stop = asyncio.Event()
        with closing(Assignments(tmp_path)) as db:
            app = Threads(
                channel([reply(1, 51), reply(2, 52)], writer), models, db, [], provisioner=service
            )
            system.interrupt = "turn"
            with pytest.raises(BindingRefused):
                await app.create(request=uid(21))
            system.interrupt = ""
            assert await app.create(request=uid(22)) == uid(52)
            folder = tmp_path / "hosted" / uid(21)
            peer = folder.with_name(uid(22))
            for failure in (False, Indeterminate(), TimeoutError()):
                system.retirement = failure
                await app.maintain_setups(stop)
                assert (folder / "identity").is_file() and db.creations.unfinished()
            system.retirement = True
            first, second = folder / "identity", peer / "identity"
            first.rename(folder / "old")
            second.rename(first)
            (folder / "old").rename(second)
            await app.maintain_setups(stop)
            assert db.creations.unfinished() and first.is_file()
            second.rename(folder / "old")
            first.rename(second)
            (folder / "old").rename(first)
            await app.maintain_setups(stop)
            assert (
                not folder.exists()
                and not db.creations.unfinished()
                and not db.creations.removals()
            )
            assert db.lookup(uid(52)) == uid(2) and second.is_file()
            with pytest.raises(BindingRefused):
                await app.create(request=uid(21))
            assert system.queries == [uid(21)] * 5
            assert len(writer.calls) == system.verifications == system.calls == 2

    asyncio.run(run())


def test_witness_arriving_during_retirement_check_prevents_removal(
    system: System, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    async def run():
        service = Provisioner(PROFILE, system)
        with closing(Assignments(tmp_path)) as db:

            async def delayed(request: str, thread: str, identity: str, binding: str) -> bool:
                db.witnessed(thread, binding, uid(200), uid(300))
                return True

            monkeypatch.setattr(system, "retired", delayed)
            system.interrupt = "turn"
            app = Threads(channel([reply(1, 51)], Writer()), models, db, [], provisioner=service)
            with pytest.raises(BindingRefused):
                await app.create(request=uid(21))
            await app.maintain_setups(asyncio.Event())
            assert not db.creations.removals()
            assert db.creations.recoverable()[0].challenge == uid(200)
            assert (tmp_path / "hosted" / uid(21) / "contact").is_file()

    asyncio.run(run())


@pytest.mark.parametrize("survivor", ["contact", "identity", "known_hosts", None])
def test_cleanup_interruption_validates_survivors_before_finishing(
    system: System, tmp_path: Path, survivor: str | None
):
    async def run():
        service = Provisioner(PROFILE, system)
        stop = asyncio.Event()
        with closing(Assignments(tmp_path)) as db:
            app = Threads(channel([reply(1, 51)], Writer()), models, db, [], provisioner=service)
            system.interrupt = "turn"
            with pytest.raises(BindingRefused):
                await app.create(request=uid(21))
            folder = tmp_path / "hosted" / uid(21)
            system.retirement = True
            original = Path.unlink

            def interrupt(path: Path, missing_ok: bool = False):
                if path.parent == folder:
                    raise OSError
                original(path, missing_ok=missing_ok)

            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(Path, "unlink", interrupt)
                await app.maintain_setups(stop)
            assert db.creations.removals() and not db.creations.unfinished()
            for path in folder.iterdir():
                if path.name != survivor:
                    path.unlink()
            if survivor is None:
                folder.rmdir()
        with closing(Assignments(tmp_path)) as db:
            system.retirement = Indeterminate()
            if survivor:
                path = folder / survivor
                saved = tmp_path / "saved"
                path.rename(saved)
                path.symlink_to(saved)
                await service.maintain(tmp_path, db.creations, stop)
                assert db.creations.removals() and path.is_symlink()
                path.unlink()
                path.write_bytes(b"changed")
                path.chmod(0o600)
                await service.maintain(tmp_path, db.creations, stop)
                assert db.creations.removals() and path.is_file()
                saved.replace(path)
            await service.maintain(tmp_path, db.creations, stop)
            assert not folder.exists() and not db.creations.removals()
            assert system.queries == [uid(21)]

    asyncio.run(run())


def test_wake_grant_changes_with_verified_route():
    one = user(1)
    before = wakes.hosted(one, uid(101))
    after = wakes.hosted(one, uid(102))
    assert before.wake_queue and after.wake_queue and before.wake_queue != after.wake_queue
    with pytest.raises(BindingRefused):
        wakes.hosted(before, uid(102))
    with pytest.raises(BindingRefused):
        wakes.hosted(one, "unverified")
