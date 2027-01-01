"""Correctness guards for table CRC and already-delivered notification replies."""
import asyncio
import random

import pytest

from bmslib import FuturesPool
from bmslib.uart.modbus_rtu import crc16_modbus, append_crc, check_crc, extract_read_frame


def bitwise(data):
    crc = 0xffff
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = (crc >> 1) ^ (0xa001 if crc & 1 else 0)
    return crc


def test_crc_table_differential():
    rng = random.Random(42)
    messages = [b'', b'123456789', bytes(range(256))]
    messages += [bytes([i]) for i in range(256)]
    messages += [rng.randbytes(n) for n in (2, 6, 8, 16, 64, 128, 255, 256, 1024)]
    for message in messages:
        for data in (message, bytearray(message), memoryview(message)):
            assert crc16_modbus(data) == bitwise(message)
    assert crc16_modbus(b'123456789') == 0x4b37


def test_crc_fragmented_frame_and_corruption():
    body = bytes([1, 3, 32]) + bytes(range(32))
    good = append_crc(body)
    assert check_crc(good)
    for i in range(len(good)):
        bad = bytearray(good)
        bad[i] ^= 1
        assert not check_crc(bad)
    for split in range(1, len(good)):
        buffer = bytearray(good[:split])
        assert extract_read_frame(buffer, 1) is None
        buffer += good[split:]
        assert extract_read_frame(buffer, 1) == (1, 3, bytes(range(32)))
        assert not buffer


def test_done_future_needs_no_wait_or_timer(monkeypatch):
    async def forbidden_wait(*args, **kwargs):
        raise AssertionError('completed reply must not schedule a wait')

    async def run():
        pool = FuturesPool()
        with pool.acquire('reply'):
            pool.set_result('reply', 123)
            monkeypatch.setattr(asyncio, 'wait', forbidden_wait)
            assert await pool.wait_for('reply', 5) == 123
        assert pool._futures == {}
    asyncio.run(run())


def test_done_cancelled_and_exception_cleanup():
    async def run():
        pool = FuturesPool()
        with pool.acquire('cancelled'):
            pool._futures['cancelled'].cancel()
            with pytest.raises(asyncio.TimeoutError):
                await pool.wait_for('cancelled', 5)
        with pool.acquire('exception'):
            pool._futures['exception'].set_exception(ValueError('bad frame'))
            with pytest.raises(ValueError, match='bad frame'):
                await pool.wait_for('exception', 5)
        assert pool._futures == {}
    asyncio.run(run())
