"""Stdlib-only client for Pilot's Turso daemon, over its Unix socket.

Mirrors the wire protocol Pilot's own `pilot.core.database.turso_daemon`
implements. Frappe cannot import Pilot's package, so this is a separate
implementation of the same protocol rather than a shared dependency.
"""

import http.client
import json
import socket

OPEN_PATH = "/v1/session/open"
EXECUTE_PATH = "/v1/session/execute"
CLOSE_PATH = "/v1/session/close"
DROP_PATH = "/v1/site/drop"
HEALTH_PATH = "/v1/health"


class TursoDaemonError(Exception):
	def __init__(self, message: str, retryable: bool = False):
		super().__init__(message)
		self.retryable = retryable


class _UnixHTTPConnection(http.client.HTTPConnection):
	def __init__(self, socket_path: str, timeout: float):
		super().__init__("localhost", timeout=timeout)
		self._socket_path = socket_path

	def connect(self):
		self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
		self.sock.settimeout(self.timeout)
		self.sock.connect(self._socket_path)


class TursoDaemonClient:
	def __init__(self, socket_path: str, timeout: float = 10):
		self.socket_path = socket_path
		self._timeout = timeout

	def open_session(self, site: str) -> str:
		return self._post(OPEN_PATH, {"site": site})["session_id"]

	def execute(self, session_id: str, sql: str, params=()):
		return self._post(EXECUTE_PATH, {"session_id": session_id, "sql": sql, "params": list(params)})

	def close_session(self, session_id: str) -> None:
		self._post(CLOSE_PATH, {"session_id": session_id})

	def drop_site(self, site: str) -> None:
		"""Forget this site's resident Database on the daemon, so a later
		session reopens its file instead of reusing a handle to a file that
		was deleted or replaced out from under it."""
		self._post(DROP_PATH, {"site": site})

	def healthy(self) -> bool:
		conn = _UnixHTTPConnection(self.socket_path, self._timeout)
		try:
			conn.request("GET", HEALTH_PATH)
			return conn.getresponse().status == 200
		except OSError:
			return False
		finally:
			conn.close()

	def _post(self, path: str, body: dict) -> dict:
		payload = json.dumps(body).encode()
		conn = _UnixHTTPConnection(self.socket_path, self._timeout)
		try:
			conn.request("POST", path, body=payload, headers={"Content-Type": "application/json"})
			response = conn.getresponse()
			result = json.loads(response.read())
			if response.status != 200:
				message = result.get("error", f"Turso daemon returned {response.status}")
				raise TursoDaemonError(message, retryable=bool(result.get("retryable")))
			return result
		except OSError as e:
			raise TursoDaemonError(f"Cannot reach the Turso daemon at {self.socket_path}: {e}") from e
		finally:
			conn.close()
