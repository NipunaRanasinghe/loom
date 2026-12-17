"""An uncertain send keeps its durable fence until its server deadline passes."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from server.core import lease_writes as writes
from tests.unit.claims_fake import keys_one_by_one


@pytest.fixture(autouse=True)
def _keys_one_by_one(monkeypatch: pytest.MonkeyPatch) -> None:
    """The multi-key tests here stub `leases.take`; a one-key fence takes no wave."""
    keys_one_by_one(monkeypatch)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [None, TimeoutError, asyncio.CancelledError])
async def test_fence_retains_only_uncertain_holder(
    monkeypatch: pytest.MonkeyPatch, failure: type[BaseException] | None
) -> None:
    state = SimpleNamespace(expired=False, deadline=0.0)

    def expire() -> None:
        state.expired = True

    lease = SimpleNamespace(name="scope", let_expire=expire)
    take = AsyncMock(return_value=lease)
    release = AsyncMock()
    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.leases, "release_shielded", release)
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 24.0)
    monkeypatch.setattr(writes.rmt_carry, "send_bound_s", lambda: 30)

    @contextmanager
    def deadline(value: float):
        state.deadline = value
        yield

    monkeypatch.setattr(writes.rmt_carry, "under_lease", deadline)

    async def work() -> None:
        async with writes.fenced("scope") as uncertain:
            uncertain(True)
            if failure:
                raise failure()
            uncertain(False)

    if failure:
        with pytest.raises(failure):
            await work()
    else:
        await work()
    assert state.expired == bool(failure)
    assert state.deadline > writes.time.monotonic()
    ttl = take.call_args.kwargs["ttl_s"]
    assert 0.4 * ttl + 30 + 5 <= ttl
    release.assert_awaited_once_with(lease)


@pytest.mark.asyncio
async def test_unavailable_fence_never_enters_writer(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(writes.leases, "take", AsyncMock(return_value=None))
    with pytest.raises(writes.BackendUnavailableError):
        async with writes.fenced("scope"):
            pytest.fail("writer admitted without fence")


def test_nested_fences_keep_the_earliest_send_deadline() -> None:
    from server.core import rmt_carry

    with rmt_carry.under_lease(10):
        with rmt_carry.under_lease(20):
            assert rmt_carry._lease_end() == 10
        with rmt_carry.under_lease(5):
            assert rmt_carry._lease_end() == 5
        assert rmt_carry._lease_end() == 10


def test_a_renewed_lease_moves_the_end_each_send_reads() -> None:
    from server.core import rmt_carry

    end = [5.0]
    with rmt_carry.under_lease(lambda: end[0]):
        with rmt_carry.under_lease(20):
            assert rmt_carry._lease_end() == 5
            end[0] = 30.0  # a renewal
            assert rmt_carry._lease_end() == 20
        assert rmt_carry._lease_end() == 30
    assert rmt_carry._lease_end() is None and not rmt_carry.sent_under_lease()


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", [False, True])
async def test_batch_admission_failure_releases_successful_peers(monkeypatch, cancel):
    entered = asyncio.Event()
    lease = SimpleNamespace(let_expire=lambda: None)
    released = AsyncMock()

    async def take(name, **kw):
        if name == "a":
            return lease
        entered.set()
        if cancel:
            await asyncio.Event().wait()
        raise RuntimeError("control store failed")

    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.leases, "release_shielded", released)

    async def write():
        async with writes.fenced_many(["a", "b"]):
            pytest.fail("a partial admission cannot write")

    task = asyncio.create_task(write())
    await entered.wait()
    if cancel:
        task.cancel()
    with pytest.raises(asyncio.CancelledError if cancel else RuntimeError):
        await task
    released.assert_awaited_once_with(lease)


@pytest.mark.asyncio
async def test_batch_checks_the_earliest_holder_before_sending(monkeypatch):
    first, second = SimpleNamespace(), SimpleNamespace()
    take = AsyncMock(side_effect=[first, second])
    release = AsyncMock()
    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.leases, "release_shielded", release)
    monkeypatch.setattr(writes.leases, "work_left", lambda lease, ttl: 0 if lease is first else 24)
    with pytest.raises(writes.FenceUnavailableError, match="expired"):
        async with writes.fenced_many(["a", "b"]):
            pytest.fail("batch admission exhausted its earliest holder")
    assert release.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("pool", [0, 1, 8, 64])
async def test_batch_release_does_not_overload_its_own_pool(monkeypatch, pool):
    names = [f"k{i}" for i in range(1000)]
    remaining = set(names)
    active = 0
    peak = 0

    async def take(name, **kw):
        return SimpleNamespace(name=name)

    async def release(lease):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        try:
            if active > (pool or 64):
                return  # a refused release leaves its durable holder in place
            await asyncio.sleep(0)
            remaining.remove(lease.name)
        finally:
            active -= 1

    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.settings, "ch_pool_maxsize", pool)
    monkeypatch.setattr(writes.settings, "ch_write_fence_concurrency", 3)
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 24)
    monkeypatch.setattr(writes.leases, "release_shielded", release)
    async with writes.fenced_many(names):
        pass
    assert not remaining, "cleanup cannot strand keys by exceeding the connection pool"
    assert peak == min(3, pool or 3)


@pytest.mark.asyncio
async def test_waiting_batch_releases_partial_admission_before_retry(monkeypatch):
    held = set()
    attempts = iter(["a", None, "a", "b"])
    elapsed = 0.0

    async def take(name, **kw):
        result = next(attempts)
        if result is None:
            return None
        held.add(result)
        return SimpleNamespace(name=result)

    async def release(lease):
        held.remove(lease.name)

    async def pause(delay):
        nonlocal elapsed
        assert held == set()
        elapsed += delay

    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.leases, "release_shielded", release)
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 24)
    monkeypatch.setattr(writes, "time", SimpleNamespace(monotonic=lambda: elapsed))
    monkeypatch.setattr(writes.asyncio, "sleep", pause)
    async with writes.fenced_many(["a", "b"], wait_s=1):
        assert held == {"a", "b"}
    assert not held


@pytest.mark.asyncio
async def test_admission_wait_stops_at_its_deadline(monkeypatch):
    elapsed = 0.0

    async def pause(delay):
        nonlocal elapsed
        elapsed += delay

    monkeypatch.setattr(writes.leases, "take", AsyncMock(return_value=None))
    monkeypatch.setattr(writes, "time", SimpleNamespace(monotonic=lambda: elapsed))
    monkeypatch.setattr(writes.asyncio, "sleep", pause)
    with pytest.raises(writes.FenceUnavailableError):
        async with writes.fenced_many(["busy"], wait_s=0.25):
            pytest.fail("a busy holder was admitted")
    assert elapsed == pytest.approx(0.25)


@pytest.mark.asyncio
@pytest.mark.parametrize("pause", [0.0, 6.0, 100.0])
async def test_holder_deadline_does_not_move_after_process_suspension(monkeypatch, pause):
    now = 100.0
    deadlines = []

    class Timeout:
        async def __aenter__(self):
            nonlocal now
            now += pause
            return self

        async def __aexit__(self, *args):
            return False

        def expired(self):
            return False

    @contextmanager
    def under(deadline):
        deadlines.append(deadline)
        yield

    monkeypatch.setattr(writes, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(writes.leases, "take", AsyncMock(return_value=SimpleNamespace()))
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 10.0)
    monkeypatch.setattr(writes.leases, "release_shielded", AsyncMock())
    monkeypatch.setattr(writes.asyncio, "timeout", lambda *args: Timeout())
    monkeypatch.setattr(writes.asyncio, "timeout_at", lambda *args: Timeout())
    monkeypatch.setattr(writes.rmt_carry, "under_lease", under)
    async with writes.fenced_many(["key"]):
        pass
    assert deadlines == [110.0]


@pytest.mark.asyncio
@pytest.mark.parametrize("sending", [False, True])
async def test_fence_deadline_is_typed_and_preserves_unknown_outcome(monkeypatch, sending):
    from unittest.mock import Mock

    from server.core.errors import BackendUnavailableError

    lease = SimpleNamespace(name="key", let_expire=Mock())
    release = AsyncMock()
    monkeypatch.setattr(writes.leases, "take", AsyncMock(return_value=lease))
    monkeypatch.setattr(writes.leases, "release_shielded", release)
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 0.001)
    with pytest.raises(BackendUnavailableError) as failed:
        async with writes.fenced_many(["key"]) as uncertain:
            uncertain(sending)
            await asyncio.Event().wait()
    assert failed.value.status_code == 503
    assert failed.value.extra["outcome_unknown"] is sending
    assert failed.value.extra["retry_after_s"] > 0
    assert lease.let_expire.call_count == int(sending)
    release.assert_awaited_once_with(lease)


@pytest.mark.asyncio
async def test_inner_timeout_keeps_its_original_error(monkeypatch):
    from unittest.mock import Mock

    lease = SimpleNamespace(name="key", let_expire=Mock())
    release = AsyncMock()
    monkeypatch.setattr(writes.leases, "take", AsyncMock(return_value=lease))
    monkeypatch.setattr(writes.leases, "release_shielded", release)
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 24)
    inner = TimeoutError("client insert outcome unknown")
    with pytest.raises(TimeoutError) as failed:
        async with writes.fenced_many(["key"]) as uncertain:
            uncertain(True)
            raise inner
    assert failed.value is inner
    lease.let_expire.assert_called_once()
    release.assert_awaited_once_with(lease)


@pytest.mark.asyncio
async def test_admission_deadline_cancels_acquisition_and_waits_for_cleanup(monkeypatch):
    entered = asyncio.Event()
    releasing = asyncio.Event()
    finish_release = asyncio.Event()
    lease = SimpleNamespace()
    deadlines = []
    timeout_at = asyncio.timeout_at

    def deadline(when):
        result = timeout_at(when)
        deadlines.append(result)
        return result

    async def take(name, **kw):
        if name == "a":
            return lease
        entered.set()
        await asyncio.Event().wait()

    async def release(held):
        assert held is lease
        releasing.set()
        await finish_release.wait()

    async def write():
        async with writes.fenced_many(["a", "b"], wait_s=60):
            pytest.fail("the expired admission cannot enter the writer")

    monkeypatch.setattr(writes.asyncio, "timeout_at", deadline)
    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.leases, "release_shielded", release)
    task = asyncio.create_task(write())
    try:
        await entered.wait()
        assert len(deadlines) == 1, "acquisition must have an absolute timeout"
        deadlines[0].reschedule(asyncio.get_running_loop().time())
        await releasing.wait()
        assert not task.done(), "the caller must wait for shielded holder cleanup"
        finish_release.set()
        with pytest.raises(writes.FenceUnavailableError):
            await task
    finally:
        finish_release.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [TimeoutError, asyncio.CancelledError])
async def test_admission_keeps_the_original_backend_error(monkeypatch, failure):
    error = failure("control store interrupted")
    monkeypatch.setattr(writes.leases, "take", AsyncMock(side_effect=error))
    with pytest.raises(failure) as failed:
        async with writes.fenced_many(["key"], wait_s=60):
            pytest.fail("failed admission cannot enter the writer")
    assert failed.value is error


@pytest.mark.asyncio
async def test_zero_wait_refuses_after_one_attempt(monkeypatch):
    take = AsyncMock(return_value=None)
    sleep = AsyncMock()
    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.asyncio, "sleep", sleep)
    with pytest.raises(writes.FenceUnavailableError):
        async with writes.fenced_many(["key"], wait_s=0):
            pytest.fail("busy admission cannot enter the writer")
    take.assert_awaited_once()
    sleep.assert_not_awaited()


@pytest.mark.asyncio
async def test_writer_can_finish_after_its_admission_budget(monkeypatch):
    loop = asyncio.get_running_loop()
    deadlines = []
    native_timeout = asyncio.timeout_at
    complete = asyncio.Event()
    lease = SimpleNamespace()
    release = AsyncMock()

    def timeout_at(when):
        result = native_timeout(when)
        deadlines.append(result)
        return result

    monkeypatch.setattr(writes.asyncio, "timeout_at", timeout_at)
    monkeypatch.setattr(writes.leases, "take", AsyncMock(return_value=lease))
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 24)
    monkeypatch.setattr(writes.leases, "release_shielded", release)
    async with writes.fenced_many(["key"], wait_s=0.05):
        admission_end = deadlines[0].when()
        handle = loop.call_at(admission_end + 0.001, complete.set)
        try:
            await complete.wait()
            assert loop.time() > admission_end
        finally:
            handle.cancel()
    release.assert_awaited_once_with(lease)
    assert len(deadlines) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("cancellations", [0, 1, 2])
@pytest.mark.parametrize("backend_cancelled", [False, True])
async def test_admission_settlement_records_every_holder_before_cancellation(
    monkeypatch, cancellations, backend_cancelled
):
    settling, finish = asyncio.Event(), asyncio.Event()
    leases = {name: SimpleNamespace(name=name) for name in ("a", "b")}
    release = AsyncMock()
    insert = AsyncMock()
    original = asyncio.CancelledError("backend admission cancelled")
    native_gather = asyncio.gather
    gathers = 0

    async def take(name, **kw):
        if backend_cancelled and name == "b":
            raise original
        return leases[name]

    async def gather(*tasks, **kw):
        nonlocal gathers
        gathers += 1
        if gathers == 2:
            settling.set()
            await finish.wait()
        return await native_gather(*tasks, **kw)

    async def write():
        async with writes.fenced_many(["a", "b"], wait_s=60):
            await insert()

    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.leases, "release_shielded", release)
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 24)
    monkeypatch.setattr(writes.asyncio, "gather", gather)
    task = asyncio.create_task(write())
    try:
        await settling.wait()
        for index in range(cancellations):
            task.cancel("admission-cancel" if index == 0 else "again")
            await asyncio.sleep(0)
        finish.set()
        if cancellations or backend_cancelled:
            with pytest.raises(asyncio.CancelledError) as caught:
                await task
            if backend_cancelled:
                assert caught.value is original
            else:
                assert caught.value.args == ("admission-cancel",)
            insert.assert_not_awaited()
        else:
            await task
            insert.assert_awaited_once()
        assert sorted(call.args[0].name for call in release.await_args_list) == (
            ["a"] if backend_cancelled else ["a", "b"]
        )
    finally:
        finish.set()
        task.cancel()
        await native_gather(task, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("cancellations", [0, 1, 2])
async def test_acquisition_cancellation_waits_for_real_take_cleanup(monkeypatch, cancellations):
    from server.core import leases
    from tests.unit.claims_fake import FakeLockTable

    accepted, finish_take = asyncio.Event(), asyncio.Event()
    releasing, finish_release = asyncio.Event(), asyncio.Event()
    insert = AsyncMock()

    class Keeper(FakeLockTable):
        async def execute(self, sql, params=None, **kw):
            if sql == leases.LOCK_RELEASE:
                releasing.set()
                await finish_release.wait()
            await super().execute(sql, params=params, **kw)
            if sql == leases.LOCK_INSERT:
                accepted.set()
                await finish_take.wait()

    keeper = Keeper()

    async def write():
        async with writes.fenced_many(["key"], ch=keeper, wait_s=60):
            await insert()

    task = asyncio.create_task(write())
    try:
        await accepted.wait()
        assert keeper.holder("key") is not None
        if cancellations:
            task.cancel("first")
        else:
            finish_take.set()
        await releasing.wait()
        if cancellations > 1:
            task.cancel("second")
            await asyncio.sleep(0)
        finish_release.set()
        if cancellations:
            with pytest.raises(asyncio.CancelledError) as caught:
                await task
            insert.assert_not_awaited()
        else:
            await task
            insert.assert_awaited_once()
        assert keeper.keys == {}, "accepted acquisition must be released before returning"
        if cancellations:
            assert caught.value.args == ("first",)
    finally:
        finish_take.set()
        finish_release.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [asyncio.CancelledError, RuntimeError])
@pytest.mark.parametrize("cancellations", [0, 1, 2])
async def test_backend_failure_cleanup_finishes_before_caller_cancellation(
    monkeypatch, failure, cancellations
):
    from server.core import leases
    from tests.unit.claims_fake import FakeLockTable

    releasing, finish_release, settling = asyncio.Event(), asyncio.Event(), asyncio.Event()
    original = failure("backend failed after accepting the holder")
    insert = AsyncMock()
    completed, interrupted = 0, False
    settle = writes._settle_tasks

    class Keeper(FakeLockTable):
        async def execute(self, sql, params=None, **kw):
            nonlocal completed, interrupted
            if sql == leases.LOCK_RELEASE:
                releasing.set()
                try:
                    await finish_release.wait()
                except BaseException:
                    interrupted = True
                    raise
                completed += 1
            await super().execute(sql, params=params, **kw)
            if sql == leases.LOCK_INSERT:
                raise original

    async def observe_settle(tasks, held):
        settling.set()
        await settle(tasks, held)

    keeper = Keeper()
    monkeypatch.setattr(writes, "_settle_tasks", observe_settle)

    async def write():
        try:
            async with writes.fenced_many(["key"], ch=keeper, wait_s=60):
                await insert()
        except (asyncio.CancelledError, leases.LeaseUnavailable) as error:
            return error
        pytest.fail("failed acquisition cannot enter the writer")

    task = asyncio.create_task(write())
    try:
        async with asyncio.timeout(3):
            await releasing.wait()
            assert keeper.holder("key") is not None
            if cancellations:
                task.cancel("caller-first")
                await settling.wait()
                await asyncio.sleep(0)
            if cancellations > 1:
                task.cancel("caller-second")
                await asyncio.sleep(0)
            finish_release.set()
            result = await task
        assert keeper.keys == {}, "backend failure must release its accepted holder"
        assert not interrupted
        assert completed == 1
        insert.assert_not_awaited()
        if cancellations:
            assert isinstance(result, asyncio.CancelledError)
            assert result.args == ("caller-first",)
        elif failure is asyncio.CancelledError:
            assert result is original
        else:
            assert isinstance(result, leases.LeaseUnavailable)
            assert result.__cause__ is original
    finally:
        finish_release.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


# What a fence refusal and a lease left to expire say in the logs.

_TAKE_FREE = writes.leases.take_free  # before the module's fixture stubs it


def _fence(scope: str, stripe: int) -> str:
    import hashlib

    return f"memory_refusal/{hashlib.sha256(scope.encode()).hexdigest()}/{stripe}"


def _short(name: str) -> str:
    digest, stripe = name.split("/")[1:]
    return f"{digest[:8]}/{stripe}"


def test_a_fence_id_is_a_digest_prefix_and_never_a_plain_name() -> None:
    name = _fence("org", 7)
    assert writes.fence_id(name) == _short(name)
    assert writes.fence_id("definition.writer/acme") == ""
    assert writes.fence_id("memory_refusal/not-a-digest/3") == ""


def test_a_gate_fence_id_names_the_gate() -> None:
    from server.memory.store import refusals

    scope = refusals._scope("user_id", "acme", "-")
    gate = refusals._gate(scope)
    assert writes.fence_id(gate) == f"{_fence(scope, 0).split('/')[1][:8]}/gate"
    assert writes.fence_id("memory_gate/acme") == ""


@pytest.mark.asyncio
async def test_a_busy_fence_names_the_key_found_busy(monkeypatch) -> None:
    from tests.unit.claims_fake import FakeLockTable

    store = FakeLockTable()
    a, b = _fence("org", 1), _fence("ns", 1)
    store.seed(b, "another-writer")
    monkeypatch.setattr(writes.leases, "take_free", _TAKE_FREE)
    with pytest.raises(writes.FenceUnavailableError) as wave:  # take_free's LeaseBusy
        async with writes.fenced_many([a, b], ch=store):
            pytest.fail("a busy key was admitted")
    assert (wave.value.kind, wave.value.fence) == ("busy", _short(b))
    with pytest.raises(writes.FenceUnavailableError) as alone:  # a take that returned None
        async with writes.fenced_many([b], ch=store):
            pytest.fail("a busy key was admitted")
    assert (alone.value.kind, alone.value.fence) == ("busy", _short(b))


@pytest.mark.asyncio
async def test_an_admission_past_its_wait_names_the_last_busy_fence(monkeypatch) -> None:
    elapsed = 0.0

    async def pause(delay):
        nonlocal elapsed
        elapsed += delay

    name = _fence("org", 4)
    monkeypatch.setattr(writes.leases, "take", AsyncMock(return_value=None))
    monkeypatch.setattr(writes, "time", SimpleNamespace(monotonic=lambda: elapsed))
    monkeypatch.setattr(writes.asyncio, "sleep", pause)
    with pytest.raises(writes.FenceUnavailableError) as failed:
        async with writes.fenced_many([name], wait_s=0.25):
            pytest.fail("a busy holder was admitted")
    assert (failed.value.kind, failed.value.fence) == ("admission_deadline", _short(name))
    monkeypatch.setattr(writes.leases, "take", AsyncMock(return_value=None))
    with pytest.raises(writes.FenceUnavailableError) as busy:
        async with writes.fenced_many([name], wait_s=0):
            pytest.fail("a busy holder was admitted")
    assert (busy.value.kind, busy.value.fence) == ("busy", _short(name))


@pytest.mark.asyncio
async def test_a_busy_take_that_uses_up_the_wait_is_an_admission_deadline(monkeypatch) -> None:
    elapsed = 0.0
    attempts = 0

    async def take(*_args, **_kw):
        nonlocal elapsed, attempts
        attempts += 1
        elapsed += 0.3
        return None

    name = _fence("org", 6)
    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes, "time", SimpleNamespace(monotonic=lambda: elapsed))
    sleep = AsyncMock()
    monkeypatch.setattr(writes.asyncio, "sleep", sleep)
    with pytest.raises(writes.FenceUnavailableError) as failed:
        async with writes.fenced_many([name], wait_s=0.25):
            pytest.fail("a busy holder was admitted")
    assert (failed.value.kind, failed.value.fence) == ("admission_deadline", _short(name))
    assert attempts == 1
    sleep.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_admission_deadline_names_the_last_busy_fence(monkeypatch) -> None:
    name = _fence("org", 5)
    attempts = 0

    async def take(*_args, **_kw):
        nonlocal attempts
        attempts += 1
        return None

    deadlines = []
    timeout_at = asyncio.timeout_at

    def deadline(when):
        deadlines.append(timeout_at(when))
        return deadlines[-1]

    async def pause(delay):
        deadlines[0].reschedule(asyncio.get_running_loop().time())
        await asyncio.Event().wait()

    monkeypatch.setattr(writes.asyncio, "timeout_at", deadline)
    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.asyncio, "sleep", pause)
    with pytest.raises(writes.FenceUnavailableError) as failed:
        async with writes.fenced_many([name], wait_s=60):
            pytest.fail("a busy holder was admitted")
    assert (failed.value.kind, failed.value.fence) == ("admission_deadline", _short(name))
    assert attempts == 1


@pytest.mark.asyncio
async def test_an_expired_write_lease_is_its_own_kind(monkeypatch) -> None:
    lease = SimpleNamespace(name="key", let_expire=lambda: None)
    monkeypatch.setattr(writes.leases, "take", AsyncMock(return_value=lease))
    monkeypatch.setattr(writes.leases, "release_shielded", AsyncMock())
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 0.0)
    with pytest.raises(writes.FenceUnavailableError) as failed:
        async with writes.fenced_many(["key"]):
            pytest.fail("an expired lease was admitted")
    assert failed.value.kind == "lease_expired"


@pytest.mark.asyncio
async def test_counting_admission_records_each_send_it_gathers(monkeypatch) -> None:
    from server.core import leases

    elapsed = 0.0
    busy_once = {"a": True}

    async def take(name, **_kw):
        if busy_once.pop(name, False):
            return None
        if name == "down":
            raise leases.LeaseUnavailable("the lease store did not answer", operation=name)
        return SimpleNamespace(name=name, let_expire=lambda: None)

    async def pause(delay):
        nonlocal elapsed
        elapsed += delay

    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.leases, "release_shielded", AsyncMock())
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 24.0)
    monkeypatch.setattr(writes, "time", SimpleNamespace(monotonic=lambda: elapsed))
    monkeypatch.setattr(writes.asyncio, "sleep", pause)
    a = _fence("org", 2)
    busy_once[a] = True

    async def send(name: str) -> None:
        async with writes.fenced_many([name], wait_s=5):
            pass

    async with writes.fenced_many(["outside"], wait_s=5):
        pass  # no list set: nothing recorded, nothing raised
    with writes.counting_admission() as waits:
        await asyncio.gather(send(a), send("b"))
        with pytest.raises(leases.LeaseUnavailable):
            await send("down")
    # b's, a's after one busy take, and the one the lease store did not answer
    assert sorted(waits, key=lambda w: w[1]) == [
        (0.0, ""),
        (0.0, ""),
        (pytest.approx(0.1), _short(a)),
    ]
    assert writes._admissions.get() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["take", "read", "wave_insert"])
async def test_a_lease_store_refusal_logs_its_fence_id_and_not_its_name(monkeypatch, where):
    from server.core import leases
    from tests.unit.claims_fake import FakeLockTable

    class Store(FakeLockTable):
        async def query_all(self, sql, params=None):
            if where == "read" and "WHERE name IN" in sql:
                raise RuntimeError("Code: 999. Coordination error: connection loss")
            return await super().query_all(sql, params)

        async def execute(self, sql, params=None, **kw):
            if sql.startswith("INSERT") and (where == "take") != ("arrayJoin" in sql):
                raise RuntimeError("Code: 999. Coordination error: connection loss")
            return await super().execute(sql, params, **kw)

    monkeypatch.setattr(writes.leases, "take_free", _TAKE_FREE)
    names = [_fence("org", 3)] if where == "take" else [_fence("org", 3), _fence("ns", 3)]
    with pytest.raises(leases.LeaseUnavailable) as failed:
        async with writes.fenced_many(names, ch=Store()):
            pytest.fail("an unanswered take was admitted")
    cause = writes.cause_summary(failed.value)
    assert cause == f"LeaseUnavailable status 503 kind=lease_store fence={_short(names[0])}"
    assert names[0].split("/")[1] not in cause and "operation=" not in cause
    plain = leases.LeaseUnavailable("x", operation="definition.writer/acme")
    assert writes.cause_summary(plain) == "LeaseUnavailable status 503 kind=lease_store fence="


def test_a_loom_error_logs_its_operation_unless_it_names_a_lease() -> None:
    from server.core.errors import BackendUnavailableError

    deadline = BackendUnavailableError("x", operation="leased_write")
    assert writes.cause_summary(deadline).endswith(" operation=leased_write")
    assert "operation" not in writes.cause_summary(BackendUnavailableError("x"))
    claim = BackendUnavailableError("x", operation="definition.writer/acme")
    assert "acme" not in writes.cause_summary(claim)


@pytest.mark.asyncio
async def test_admission_does_not_retry_an_unanswered_lease_store(monkeypatch) -> None:
    from server.core import leases
    from tests.unit.claims_fake import FakeLockTable

    store = FakeLockTable()
    store.down = True
    names = [_fence("org", 6), _fence("ns", 6)]
    monkeypatch.setattr(writes.leases, "take_free", _TAKE_FREE)
    sleep = AsyncMock()
    monkeypatch.setattr(writes.asyncio, "sleep", sleep)
    with pytest.raises(leases.LeaseUnavailable):
        async with writes.fenced_many(names, ch=store, wait_s=60):
            pytest.fail("an unanswered take was admitted")
    assert len(store.sql) == 1 and "WHERE name IN" in store.sql[0]  # one read, no retry
    sleep.assert_not_awaited()
    assert store.keys == {}


@pytest.mark.asyncio
async def test_a_take_whose_release_failed_leaves_its_key_busy(monkeypatch) -> None:
    from server.core import leases
    from tests.unit.claims_fake import FakeLockTable

    class Store(FakeLockTable):
        async def execute(self, sql, params=None, **kw):
            if "DELETE" not in sql:  # the insert lands, unanswered; the release fails
                await super().execute(sql, params, **kw)
            raise RuntimeError("Code: 999. Coordination error: operation timeout")

    store = Store()
    names = [_fence("org", 8), _fence("ns", 8)]
    monkeypatch.setattr(writes.leases, "take_free", _TAKE_FREE)
    with pytest.raises(leases.LeaseUnavailable):
        async with writes.fenced_many(names, ch=store):
            pytest.fail("an unanswered take was admitted")
    assert set(store.keys) == set(names)  # left to its TTL
    store.execute = FakeLockTable.execute.__get__(store)  # type: ignore[method-assign]
    with pytest.raises(writes.FenceUnavailableError) as busy:
        async with writes.fenced_many(names, ch=store):
            pytest.fail("a key left held was admitted")
    assert busy.value.kind == "busy" and busy.value.fence in {_short(n) for n in names}


def _named_leases(monkeypatch) -> list[SimpleNamespace]:
    from unittest.mock import Mock

    made: list[SimpleNamespace] = []

    async def take(name, **_kw):
        made.append(SimpleNamespace(name=name, let_expire=Mock()))
        return made[-1]

    monkeypatch.setattr(writes.leases, "take", take)
    monkeypatch.setattr(writes.leases, "release_shielded", AsyncMock())
    monkeypatch.setattr(writes.leases, "work_left", lambda *args: 24.0)
    return made


def _late() -> BaseException:
    from server.core.ch import LateSendError

    return LateSendError("rmt carry: a write to loom.memory reached the server too late; retry")


def _refused() -> BaseException:
    from clickhouse_connect.driver.exceptions import DatabaseError

    return DatabaseError("Code: 241. DB::Exception: Memory limit exceeded. (MEMORY_LIMIT_EXCEEDED)")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "cause"),
    [
        (_late, "LateSendError status 503"),
        (lambda: TimeoutError("insert outcome unknown"), "TimeoutError"),
        (_refused, "DatabaseError code 241"),
        (asyncio.CancelledError, "CancelledError"),
    ],
)
async def test_an_uncertain_send_logs_the_fences_it_leaves_to_expire(
    monkeypatch, caplog, error, cause
) -> None:
    import logging

    made = _named_leases(monkeypatch)
    names = [_fence("org", 9), _fence("ns", 9), "memory_insert/acme/k"]
    failure = error()
    with caplog.at_level(logging.WARNING, logger=writes.__name__):
        with pytest.raises(type(failure)):
            async with writes.fenced_many(names) as mark:
                mark(True)
                raise failure
    lines = [r.getMessage() for r in caplog.records if "left to expire" in r.getMessage()]
    assert len(lines) == 1
    line = lines[0]
    assert line.startswith(
        f"lease_writes: fences left to expire: fences=3 ids={_short(names[0])},{_short(names[1])}"
        " held_s="
    )
    assert " ttl_s=" in line and line.endswith(f" cause={cause}")
    assert "acme" not in line
    assert all(lease.let_expire.called for lease in made)


@pytest.mark.asyncio
@pytest.mark.parametrize("marked", ["never", "cleared"])
async def test_a_send_that_is_not_uncertain_logs_no_fences_left(monkeypatch, caplog, marked):
    import logging

    made = _named_leases(monkeypatch)
    with caplog.at_level(logging.WARNING, logger=writes.__name__):
        with pytest.raises(TimeoutError):
            async with writes.fenced_many([_fence("org", 10)]) as mark:
                if marked == "cleared":
                    mark(True)
                    mark(False)
                raise TimeoutError("after the send's answer")
    assert "left to expire" not in caplog.text
    assert not any(lease.let_expire.called for lease in made)
