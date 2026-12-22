# © Copyright 2025-2026, Query.Farm LLC - https://query.farm
# SPDX-License-Identifier: Apache-2.0

"""The Windows named-pipe server's accept loop."""

import sys
import threading
import uuid

import pytest

from tests._fixture_service import RpcFixtureService, RpcFixtureServiceImpl
from vgi_rpc.rpc import RpcServer
from vgi_rpc.rpc._transport import serve_named_pipe

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows named pipes")


def test_client_gone_before_accept_does_not_stop_the_server(monkeypatch: pytest.MonkeyPatch) -> None:
    """A launcher's liveness probe opens and closes the pipe; the next client must still be served."""
    import win32file
    import win32pipe

    name = rf"\\.\pipe\vgi-rpc-test-{uuid.uuid4().hex}"
    access = win32file.GENERIC_READ | win32file.GENERIC_WRITE

    def connect() -> None:
        win32file.CloseHandle(win32file.CreateFile(name, access, 0, None, win32file.OPEN_EXISTING, 0, None))

    accept = win32pipe.ConnectNamedPipe
    accepts = 0
    waiting = threading.Event()

    def accept_after_a_probe(handle: object, overlapped: object) -> object:
        nonlocal accepts
        accepts += 1
        if accepts == 1:
            connect()  # between CreateNamedPipe and ConnectNamedPipe: ERROR_NO_DATA
        else:
            waiting.set()
        return accept(handle, overlapped)

    monkeypatch.setattr(win32pipe, "ConnectNamedPipe", accept_after_a_probe)
    server = RpcServer(RpcFixtureService, RpcFixtureServiceImpl())
    thread = threading.Thread(target=serve_named_pipe, args=(server, name), kwargs={"threaded": True}, daemon=True)
    thread.start()
    assert waiting.wait(10), "the server stopped accepting"
    connect()
    assert thread.is_alive()
