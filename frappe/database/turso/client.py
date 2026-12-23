"""Stdlib-only client for Pilot's Turso daemon, over its Unix socket.

Mirrors the wire protocol Pilot's own `pilot.core.database.turso_daemon`
implements. Frappe cannot import Pilot's package, so this is a separate
implementation of the same protocol rather than a shared dependency.

Every request and response is a 4-byte big-endian length prefix followed by
that many bytes of JSON - no HTTP: this is a private, trusted,
single-client-at-a-time protocol, and HTTP's own framing (a status line,
headers parsed through the stdlib's `email`-based parser) cost real time per
call for no benefit here. One connection stays open across every call for a
session until it closes, instead of reconnecting per statement.
"""

import contextlib
import json
import socket
import struct

OPEN_OP = "open"
EXECUTE_OP = "execute"
CLOSE_OP = "close"
DROP_OP = "drop"
HEALTH_OP = "health"

_HEADER = struct.Struct(">I")


class TursoDaemonError(Exception):
	def __init__(self, message: str, retryable: bool = False):
		super().__init__(message)
		self.retryable = retryable


def _read_frame(stream) -> bytes | None:
	header = stream.read(_HEADER.size)
	if not header:
		return None
	if len(header) != _HEADER.size:
		raise ConnectionError("connection closed mid-frame")
	(length,) = _HEADER.unpack(header)
	payload = stream.read(length)
	if len(payload) != length:
		raise ConnectionError("connection closed mid-frame")
	return payload


def _write_frame(stream, message: dict) -> None:
	payload = json.dumps(message).encode()
	stream.write(_HEADER.pack(len(payload)))
	stream.write(payload)
	stream.flush()


class TursoDaemonClient:
	def __init__(self, socket_path: str, timeout: float = 10):
		self.socket_path = socket_path
		self._timeout = timeout
		self._sock: socket.socket | None = None
		self._rfile = None
		self._wfile = None

	def open_session(self, site: str) -> str:
		return self._send(OPEN_OP, {"site": site})["session_id"]

	def execute(self, session_id: str, sql: str, params=()):
		return self._send(EXECUTE_OP, {"session_id": session_id, "sql": sql, "params": list(params)})

	def close_session(self, session_id: str) -> None:
		try:
			self._send(CLOSE_OP, {"session_id": session_id})
		finally:
			self.close()

	def drop_site(self, site: str) -> None:
		"""Forget this site's resident Database on the daemon, so a later
		session reopens its file instead of reusing a handle to a file that
		was deleted or replaced out from under it."""
		try:
			self._send(DROP_OP, {"site": site})
		finally:
			self.close()

	def healthy(self) -> bool:
		try:
			self._send(HEALTH_OP, {})
			return True
		except TursoDaemonError:
			return False
		finally:
			self.close()

	def close(self) -> None:
		for stream in (self._rfile, self._wfile, self._sock):
			if stream is not None:
				with contextlib.suppress(OSError):
					stream.close()
		self._sock = self._rfile = self._wfile = None

	def _connect(self) -> None:
		sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
		sock.settimeout(self._timeout)
		try:
			sock.connect(self.socket_path)
		except OSError as e:
			sock.close()
			raise TursoDaemonError(f"Cannot reach the Turso daemon at {self.socket_path}: {e}") from e
		# Once connected, a statement may legitimately take longer than the
		# connect timeout - no other engine here caps how long a query may
		# run, so neither does this.
		sock.settimeout(None)
		self._sock = sock
		self._rfile = sock.makefile("rb")
		self._wfile = sock.makefile("wb")

	def _send(self, op: str, body: dict) -> dict:
		if self._sock is None:
			self._connect()
		try:
			_write_frame(self._wfile, {"op": op, **body})
			frame = _read_frame(self._rfile)
		except OSError as e:
			self.close()
			raise TursoDaemonError(f"Cannot reach the Turso daemon at {self.socket_path}: {e}") from e
		if frame is None:
			self.close()
			raise TursoDaemonError(f"Turso daemon at {self.socket_path} closed the connection")
		result = json.loads(frame)
		if not result.get("ok"):
			raise TursoDaemonError(
				result.get("error", "Turso daemon returned an error"), retryable=bool(result.get("retryable"))
			)
		return result
