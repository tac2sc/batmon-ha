"""Offline scanner/notification/proxy lifecycle and allocation regressions."""

import asyncio
import logging
from types import SimpleNamespace

import pytest

from bmslib.ble import bt
from bmslib.ble.esphome_proxy import bootstrap


ADDRESS = 'AA:BB:CC:DD:EE:FF'


def _bare_bms(client):
    """Skip transport construction: these tests must never access an adapter."""
    bms = object.__new__(bt.BtBms)
    bms.client = client
    bms.address = ADDRESS
    bms.name = 'synthetic'
    bms.logger = logging.getLogger(__name__)
    bms._adapter = None
    return bms


def test_cancel_orphan_unsubscribe_never_resubscribes():
    async def run():
        entered = asyncio.Event()
        started = []

        class Client:
            async def stop_notify(self, char):
                entered.set()
                await asyncio.Future()

            async def start_notify(self, char, callback, **kwargs):
                started.append(char)

        task = asyncio.create_task(_bare_bms(Client()).start_notify(['first', 'fallback'], None))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert started == []

    asyncio.run(run())


def test_cancel_subscribe_never_tries_fallback():
    async def run():
        entered = asyncio.Event()
        stopped = []

        class Client:
            async def stop_notify(self, char):
                stopped.append(char)

            async def start_notify(self, char, callback, **kwargs):
                entered.set()
                await asyncio.Future()

        task = asyncio.create_task(_bare_bms(Client()).start_notify(['first', 'fallback'], None))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert stopped == ['first']

    asyncio.run(run())


def test_orphan_unsubscribe_error_preserves_subscribe_fallback():
    async def run():
        calls = []
        callback = object()

        class Client:
            async def stop_notify(self, char):
                calls.append(('stop', char))
                raise RuntimeError('no subscription')

            async def start_notify(self, char, cb, **kwargs):
                calls.append(('start', char))
                assert cb is callback and kwargs == {'response': True}
                if char == 'first':
                    raise RuntimeError('missing characteristic')

        bms = _bare_bms(Client())
        assert await bms.start_notify(['first', 'fallback'], callback, response=True) == 'fallback'
        assert calls == [('stop', 'first'), ('start', 'first'),
                         ('stop', 'fallback'), ('start', 'fallback')]

    asyncio.run(run())


def _scanner_setup(monkeypatch, devices):
    class Scanner:
        instances = []

        def __init__(self, **kwargs):
            self.discovered_devices = devices
            self.stops = 0
            self.starts = 0
            self.instances.append(self)

        async def start(self):
            self.starts += 1

        async def stop(self):
            self.stops += 1

    monkeypatch.setattr(bt, 'BleakScanner', Scanner)
    monkeypatch.setattr(bt.BtBms, 'shutdown', False)
    return Scanner


@pytest.mark.parametrize('address', [ADDRESS.lower(), ADDRESS, '00000000-0000-0000-0000-000000000abc'])
def test_scanner_match_and_reconnect(monkeypatch, address):
    async def run():
        scanner = _scanner_setup(monkeypatch, [SimpleNamespace(address=address.lower())])
        connects = []
        bms = _bare_bms(SimpleNamespace())
        bms.address = address

        async def connect(timeout, scan_on_not_found):
            connects.append((timeout, scan_on_not_found))

        bms._connect_client = connect
        for _ in range(3):
            await bms._connect_with_scanner(timeout=12)
        assert connects == [(6, False)] * 3
        assert len(scanner.instances) == 3
        assert all(s.starts == s.stops == 1 for s in scanner.instances)

    asyncio.run(run())


def test_scanner_success_does_not_normalize_unrelated_devices(monkeypatch):
    class CountedAddress(str):
        calls = 0

        def upper(self):
            type(self).calls += 1
            return super().upper()

    async def run():
        devices = [SimpleNamespace(address=CountedAddress(ADDRESS.lower()))]
        devices += [SimpleNamespace(address=CountedAddress(str(i))) for i in range(32)]
        _scanner_setup(monkeypatch, devices)
        bms = _bare_bms(SimpleNamespace())

        async def connect(**kwargs):
            pass

        bms._connect_client = connect
        await bms._connect_with_scanner()
        assert CountedAddress.calls == 1

    asyncio.run(run())


def test_scanner_retry_count_delays_and_missing_diagnostics(monkeypatch):
    async def run():
        scanner = _scanner_setup(monkeypatch, [SimpleNamespace(address='other')])
        delays = []
        disconnects = []

        async def sleep(delay):
            delays.append(delay)

        async def disconnect():
            disconnects.append(1)

        monkeypatch.setattr(bt.asyncio, 'sleep', sleep)
        bms = _bare_bms(SimpleNamespace(disconnect=disconnect))
        with pytest.raises(bt.BleakDeviceNotFoundError) as exc:
            await bms._connect_with_scanner()
        assert "(found {'other'})" in str(exc.value)
        assert delays == [0.2 * 1.5 ** attempt for attempt in range(1, 8)]
        assert len(disconnects) == 8
        assert scanner.instances[0].stops == 1

    asyncio.run(run())


def test_scanner_connect_failure_retries_then_recovers(monkeypatch):
    async def run():
        scanner = _scanner_setup(monkeypatch, [SimpleNamespace(address=ADDRESS)])
        delays, attempts, disconnects = [], [], []

        async def sleep(delay):
            delays.append(delay)

        async def disconnect():
            disconnects.append(1)

        async def connect(timeout, scan_on_not_found):
            attempts.append((timeout, scan_on_not_found))
            if len(attempts) < 3:
                raise RuntimeError('temporary connect failure')

        monkeypatch.setattr(bt.asyncio, 'sleep', sleep)
        bms = _bare_bms(SimpleNamespace(disconnect=disconnect))
        bms._connect_client = connect
        await bms._connect_with_scanner(timeout=8)
        assert attempts == [(4, False)] * 3
        assert delays == [0.2 * 1.5, 0.2 * 1.5 ** 2]
        assert len(disconnects) == 2
        assert scanner.instances[0].stops == 1

    asyncio.run(run())


def test_scanner_cancellation_stops_scan_and_allows_reconnect(monkeypatch):
    async def run():
        scanner = _scanner_setup(monkeypatch, [SimpleNamespace(address=ADDRESS)])
        entered = asyncio.Event()
        attempts = []

        async def connect(**kwargs):
            attempts.append(kwargs)
            if len(attempts) == 1:
                entered.set()
                await asyncio.Future()

        bms = _bare_bms(SimpleNamespace())
        bms._connect_client = connect
        task = asyncio.create_task(bms._connect_with_scanner())
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert scanner.instances[0].stops == 1
        await bms._connect_with_scanner()
        assert len(attempts) == 2
        assert all(s.stops == 1 for s in scanner.instances)

    asyncio.run(run())


@pytest.mark.parametrize('async_stop', [False, True])
def test_proxy_shutdown_drains_start_tasks_before_manager(monkeypatch, async_stop):
    async def run():
        events = []
        entered = asyncio.Event()

        async def start():
            entered.set()
            try:
                await asyncio.Future()
            finally:
                # Cleanup may itself suspend; one sleep(0) in the caller is not enough.
                await asyncio.sleep(0)
                events.append('startup cleanup')

        task = asyncio.create_task(start())
        await entered.wait()
        tasks = {task}
        task.add_done_callback(tasks.discard)

        def manager_stop():
            assert task.done()
            events.append('manager stop')

        async def manager_stop_async():
            manager_stop()

        async def conn_stop():
            events.append('connection stop')

        monkeypatch.setattr(bootstrap, '_start_tasks', tasks)
        monkeypatch.setattr(bootstrap, '_conns', [SimpleNamespace(stop=conn_stop)])
        monkeypatch.setattr(bootstrap, '_manager', SimpleNamespace(
            async_stop=manager_stop_async if async_stop else manager_stop))
        await bootstrap.stop_proxies()
        # Ensure the assertion cannot leave a task running in the baseline case.
        drained_on_return = task.done()
        await asyncio.gather(task, return_exceptions=True)
        assert drained_on_return
        assert not tasks
        assert bootstrap._conns == []
        assert events == ['connection stop', 'startup cleanup', 'manager stop']
        await bootstrap.stop_proxies()  # idempotent task/connection cleanup

    asyncio.run(run())
