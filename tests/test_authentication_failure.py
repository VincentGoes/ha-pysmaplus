"""Regression tests for the coordinator callback without a running HA instance.

Run with: python -m unittest discover -s tests -v
The integration's pysma-plus dependency must be installed.
"""

import ast
import asyncio
import logging
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pysmaplus as pysma
from pysmaplus.device_speedwire import SMAspeedwireINV

SOURCE = Path(__file__).resolve().parents[1] / "custom_components/pysmaplus/__init__.py"


class UpdateFailed(Exception):
    """Stand-in for HA's coordinator exception in this isolated callback test."""

    def __init__(self, message, *, retry_after=None):
        super().__init__(message)
        self.retry_after = retry_after


def load_update_callback(device, *, access="ennexos", scan_interval=5):
    """Load the actual nested callback while replacing only its HA context."""
    tree = ast.parse(SOURCE.read_text())
    setup = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "async_setup_entry"
    )
    callback = next(
        node
        for node in setup.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "async_update_data"
    )
    close_device = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_async_close_device"
    )
    factory = ast.parse(
        "def factory():\n    retry_delay = 0\n    return async_update_data\n"
    )
    factory.body[0].body.insert(1, callback)
    factory.body.insert(0, close_device)
    namespace = {
        "pysma": pysma,
        "Device": pysma.Device,
        "SMAspeedwireINV": SMAspeedwireINV,
        "sma": device,
        "sensor_def": [],
        "access": access,
        "classic_speedwire": access == "speedwireinv",
        "scan_interval": scan_interval,
        "device_id": "IGULD:SELF",
        "_LOGGER": logging.getLogger("test.pysmaplus.coordinator"),
        "UpdateFailed": UpdateFailed,
    }
    exec(compile(factory, str(SOURCE), "exec"), namespace)
    return namespace["factory"]()


class AuthenticationFailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_terminal_authentication_failure_is_an_update_failure(self):
        error = pysma.exceptions.SmaAuthenticationException("HTTP 401 after retry")
        device = SimpleNamespace(read=AsyncMock(side_effect=error))
        with self.assertLogs("test.pysmaplus.coordinator", level="WARNING"):
            with self.assertRaises(UpdateFailed) as caught:
                await load_update_callback(device)()
        self.assertIs(caught.exception.__cause__, error)
        self.assertIsNone(caught.exception.retry_after)
        device.read.assert_awaited_once()

    async def test_connection_failure_remains_an_update_failure(self):
        error = pysma.exceptions.SmaConnectionException("Disconnected")
        device = SimpleNamespace(read=AsyncMock(side_effect=error))
        with self.assertLogs("test.pysmaplus.coordinator", level="WARNING"):
            with self.assertRaises(UpdateFailed) as caught:
                await load_update_callback(device)()
        self.assertIs(caught.exception.__cause__, error)

    async def test_successful_read_remains_successful(self):
        device = SimpleNamespace(read=AsyncMock(return_value=True))
        with self.assertNoLogs("test.pysmaplus.coordinator", level="WARNING"):
            self.assertIsNone(await load_update_callback(device)())
        device.read.assert_awaited_once_with([], "IGULD:SELF")


class ClassicSpeedwireRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_timeout_closes_old_session_and_next_poll_recovers(self):
        device = SMAspeedwireINV("127.0.0.1", "user", "0000")
        loop = asyncio.get_running_loop()
        old_protocol = SimpleNamespace(
            future=loop.create_future(),
            _commandFuture=loop.create_future(),
            logoff=AsyncMock(),
        )
        pending_query = old_protocol.future
        old_transport = Mock()
        old_transport.is_closing.side_effect = lambda: old_transport.close.called
        device._protocol = old_protocol
        device._transport = old_transport

        async def open_session():
            self.assertIsNone(device._transport)
            self.assertIsNone(device._protocol)
            device._protocol = SimpleNamespace(
                sensors={"power": object()}, future=None, _commandFuture=None
            )

        device.new_session = AsyncMock(side_effect=open_session)
        device.read = AsyncMock(side_effect=[TimeoutError(), True, TimeoutError()])
        update = load_update_callback(device, access="speedwireinv", scan_interval=30)

        with self.assertRaises(UpdateFailed) as caught:
            await update()
        self.assertEqual(caught.exception.retry_after, 30)
        device.new_session.assert_not_awaited()
        old_transport.close.assert_called_once()
        self.assertTrue(pending_query.cancelled())
        self.assertTrue(old_protocol._commandFuture.cancelled())

        await update()
        device.new_session.assert_awaited_once()
        with self.assertRaises(UpdateFailed) as caught:
            await update()
        self.assertEqual(caught.exception.retry_after, 30)
        device.new_session.assert_awaited_once()

    async def test_no_data_and_failed_session_reopen_back_off_to_cap(self):
        device = SMAspeedwireINV("127.0.0.1", "user", "0000")
        device.read = AsyncMock(return_value=True)
        device.new_session = AsyncMock(side_effect=TimeoutError())
        update = load_update_callback(device, access="speedwireinv", scan_interval=300)

        for delay in (300, 600, 900, 900):
            with self.assertRaises(UpdateFailed) as caught:
                await update()
            self.assertEqual(caught.exception.retry_after, delay)
        device.read.assert_awaited_once()
        self.assertEqual(device.new_session.await_count, 3)


if __name__ == "__main__":
    unittest.main()
