# TP-Link power request timeout and recovery tests
#
# Copyright (C) 2026 Justin Hayes <justinh@rahb.ca>
#
# This file may be distributed under the terms of the GNU GPLv3 license.

from __future__ import annotations
import asyncio
import unittest
from typing import Any
from unittest.mock import AsyncMock, Mock, patch
from moonraker.components.power import TPLinkSmartPlug
from moonraker.utils.exceptions import ServerError


class TestTPLinkTimeout(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.timeout_patch = patch.object(
            TPLinkSmartPlug, "REQUEST_TIMEOUT", 0.05, create=True
        )
        self.timeout_patch.start()
        self.addCleanup(self.timeout_patch.stop)
        self.tasks: set[asyncio.Task[Any]] = set()
        self.received = asyncio.Event()
        self.disconnected = asyncio.Event()
        self.attempts = 0
        self.partial = False
        self.listener = await asyncio.start_server(
            self.handle_plug, "127.0.0.1", 0
        )
        self.device = TPLinkSmartPlug.__new__(TPLinkSmartPlug)
        self.device.addr = "127.0.0.1"
        self.device.port = self.listener.sockets[0].getsockname()[1]
        self.device.timer = ""
        self.device.output_id = None
        self.device.name = "test"
        self.device.type = "tplink_smartplug"
        self.device.state = "off"
        self.device.request_lock = asyncio.Lock()
        self.device.restrict_actions = True
        self.device.locked_while_printing = False
        self.device._poll_task = None
        self.device.server = Mock()
        self.device.server.error = ServerError
        self.device.server.is_verbose_enabled.return_value = False
        self.device.server.get_event_loop.return_value.get_loop_time = (
            asyncio.get_running_loop().time
        )

    async def asyncTearDown(self) -> None:
        self.listener.close()
        await self.listener.wait_closed()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def handle_plug(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.tasks.add(task)
        try:
            header = await reader.readexactly(4)
            await reader.readexactly(int.from_bytes(header, "big"))
            self.attempts += 1
            if self.attempts == 1:
                if self.partial:
                    writer.write(b"\x00\x00\x00\x0a\x01")
                    await writer.drain()
                self.received.set()
                self.assertEqual(await reader.read(), b"")
                self.disconnected.set()
            else:
                writer.write(self.device._encrypt({
                    "system": {"get_sysinfo": {"relay_state": 0}}
                }))
                await writer.drain()
        except asyncio.IncompleteReadError:
            # A cancelled client may disconnect before writing its request.
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    async def check_recovery(self) -> None:
        first = asyncio.create_task(self.device.process_request("status"))
        second = None
        try:
            await asyncio.wait_for(self.received.wait(), 1.)
            second = asyncio.create_task(self.device.process_request("status"))
            await asyncio.sleep(0)
            self.assertFalse(second.done())
            with patch("moonraker.components.power.logging.exception"):
                self.assertEqual(await asyncio.wait_for(first, 0.5), "error")
                self.assertEqual(await asyncio.wait_for(second, 0.5), "off")
            await asyncio.wait_for(self.disconnected.wait(), 0.5)
            self.assertFalse(self.device.request_lock.locked())
            self.assertEqual(self.attempts, 2)
        finally:
            pending = [task for task in (first, second) if task is not None]
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

    async def test_no_reply_releases_lock_and_queued_request_recovers(self) -> None:
        await self.check_recovery()

    async def test_partial_reply_releases_lock_and_recovers(self) -> None:
        self.partial = True
        await self.check_recovery()

    async def test_connection_attempt_has_a_deadline(self) -> None:
        async def stalled_connect(*args: Any, **kwargs: Any) -> Any:
            await asyncio.Event().wait()

        with patch("moonraker.components.power.asyncio.open_connection",
                   side_effect=stalled_connect):
            with patch("moonraker.components.power.logging.exception"):
                with self.assertRaisesRegex(ServerError, "Error sending tplink"):
                    await asyncio.wait_for(
                        self.device._send_tplink_command("info"), 0.5
                    )

    async def test_cancellation_is_not_converted_to_a_device_error(self) -> None:
        request = asyncio.create_task(self.device._send_tplink_command("info"))
        try:
            await asyncio.wait_for(self.received.wait(), 1.)
            request.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await request
            await asyncio.wait_for(self.disconnected.wait(), 0.5)
        finally:
            request.cancel()
            await asyncio.gather(request, return_exceptions=True)

    async def test_timeout_skips_cancelled_connection_teardown(self) -> None:
        async def stalled_close() -> None:
            await asyncio.sleep(0.1)

        reader = asyncio.StreamReader()
        writer = Mock()
        writer.drain = AsyncMock()
        writer.wait_closed = AsyncMock(side_effect=stalled_close)
        with patch("moonraker.components.power.asyncio.open_connection",
                   new=AsyncMock(return_value=(reader, writer))):
            with patch("moonraker.components.power.logging.exception"):
                with self.assertRaisesRegex(ServerError, "Error sending tplink"):
                    await asyncio.wait_for(
                        self.device._send_tplink_command("info"), 0.5
                    )
        writer.close.assert_called_once()
        writer.wait_closed.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
