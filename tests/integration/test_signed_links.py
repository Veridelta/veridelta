# Copyright 2026 The Veridelta Contributors
# SPDX-License-Identifier: Apache-2.0

"""Hold every failed read of a signed link to a message with no query in it.

A pre-signed URL or a SAS token grants access to the object for as long as it
lasts, whatever the read's outcome. Polars names the object it asked for three
ways when a read fails: by the URL it was given, by the URL it requested, and
by the path and query alone, with no scheme. A local HTTP server answers each
request with a status, or nothing listens at all, so the messages here are the
ones the installed Polars writes.
"""

from __future__ import annotations

import http.server
import json
import socket
import subprocess
import threading
from typing import TYPE_CHECKING, ClassVar

import pytest

from veridelta.engine import DiffEngine, LoaderFactory
from veridelta.exceptions import ConnectorError
from veridelta.models import DiffConfig, SourceConfig

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

pytestmark = [pytest.mark.integration]

_SIGNATURE = "SIGNATURE-do-not-print"
_QUERY = f"sv=2021-08-06&se=2030-01-01T00%3A00%3A00Z&sp=r&sig={_SIGNATURE}%2Fabc%3D"
"""A SAS token's query: no part of it may reach an error, its parameter names included."""

_PARTS = (_SIGNATURE, "sig=", "sv=2021", "se=2030", "sp=r")


class _Refusing(http.server.BaseHTTPRequestHandler):
    """Answer every request with the status the test set."""

    status: ClassVar[int] = 403

    def do_GET(self) -> None:
        """Send the status, with a body such as an object store's."""
        body = b"<Error><Code>AuthenticationFailed</Code></Error>"
        self.send_response(type(self).status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_HEAD(self) -> None:
        """Answer a request for the headers alone as any other."""
        self.do_GET()

    def log_message(self, format: str, *args: object) -> None:
        """Keep the server's request log out of the test output."""


@pytest.fixture(scope="module")
def server() -> Iterator[int]:
    """Serve on a free local port, and yield the port."""
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Refusing)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield httpd.server_address[1]
    httpd.shutdown()
    httpd.server_close()
    thread.join()


@pytest.fixture
def closed_port() -> int:
    """Return a local port that nothing listens on."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
    return port


def _url(port: int, kind: str) -> str:
    return f"http://127.0.0.1:{port}/lake/orders.{kind}?{_QUERY}"


def _assert_no_query(text: str) -> None:
    for part in _PARTS:
        assert part not in text, part


@pytest.mark.parametrize("kind", ["csv", "parquet", "ndjson"])
class TestFailedReadOfASignedLink:
    """A signed link that cannot be read, in each format Polars scans from a URL."""

    @pytest.mark.parametrize("status", [401, 403, 500])
    def test_a_refused_request_names_the_file_without_its_query(
        self, server: int, kind: str, status: int, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Ensure the error holds the status, and the file by scheme, host, and path alone."""
        _Refusing.status = status
        url = _url(server, kind)

        with pytest.raises(ConnectorError) as caught:
            LoaderFactory.load(SourceConfig(path=url))

        message = str(caught.value)
        shown = f"http://127.0.0.1:{server}/lake/orders.{kind}"
        assert message.startswith(f"Reading the {kind} file '{shown}' failed: ")
        assert f"status code: {status}" in message
        assert f"lake/orders.{kind})" in message
        _assert_no_query(message)
        _assert_no_query(caplog.text)
        assert caught.value.__cause__ is None
        assert caught.value.__suppress_context__ is True

    @pytest.mark.parametrize("opening", ["flag&", "&"])
    def test_a_query_whose_first_parameter_has_no_value_is_left_out_too(
        self, server: int, kind: str, opening: str
    ) -> None:
        """Ensure a signature after `?flag&` or `?&` is no more printed than one after `?sv=`.

        Polars names the path and query alone, with no scheme, and such a
        query does not open with a name and a value.
        """
        _Refusing.status = 403
        url = f"http://127.0.0.1:{server}/lake/orders.{kind}?{opening}{_QUERY}"

        with pytest.raises(ConnectorError) as caught:
            LoaderFactory.load(SourceConfig(path=url))

        assert "status code: 403" in str(caught.value)
        assert "flag" not in str(caught.value)
        _assert_no_query(str(caught.value))

    def test_a_refused_connection_names_the_file_without_its_query(
        self, closed_port: int, kind: str
    ) -> None:
        """Ensure a host that does not answer is named the same way."""
        with pytest.raises(ConnectorError) as caught:
            LoaderFactory.load(SourceConfig(path=_url(closed_port, kind)))

        assert f"'http://127.0.0.1:{closed_port}/lake/orders.{kind}' failed: " in str(caught.value)
        _assert_no_query(str(caught.value))

    def test_a_run_prints_no_query(self, server: int, kind: str, tmp_path: Path) -> None:
        """Ensure neither stream of `veridelta run --json` holds any part of the query.

        A workflow keeps both streams in its log, and the GitHub Action
        uploads the result, so a query printed here outlives the run.
        """
        _Refusing.status = 403
        local = tmp_path / "modern.csv"
        local.write_text("id\n1\n")

        printed = subprocess.run(
            ["veridelta", "run", _url(server, kind), str(local), "--key", "id", "--json"],
            capture_output=True,
            text=True,
            check=False,
        )

        assert printed.returncode == 3
        assert json.loads(printed.stdout)["error"]["type"] == "ConnectorError"
        assert "status code: 403" in printed.stderr
        _assert_no_query(printed.stdout)
        _assert_no_query(printed.stderr)


def test_a_comparison_names_the_side_without_its_query(server: int, tmp_path: Path) -> None:
    """Ensure the Python API's own error, from a run of two sides, holds no query either."""
    _Refusing.status = 401
    local = tmp_path / "modern.csv"
    local.write_text("id\n1\n")

    with pytest.raises(ConnectorError) as caught:
        DiffEngine.run_from_configs(
            DiffConfig(primary_keys=["id"]),
            SourceConfig(path=_url(server, "csv")),
            SourceConfig(path=str(local)),
        )

    _assert_no_query(str(caught.value))
