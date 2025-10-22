import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

if "aiohttp" not in sys.modules:
    stub = types.ModuleType("aiohttp")

    class ClientError(Exception):
        pass

    class ClientResponseError(ClientError):
        def __init__(self, request_info=None, history=None, status=None, message="", headers=None):
            super().__init__(message)
            self.request_info = request_info
            self.history = history
            self.status = status
            self.headers = headers or {}

    class ClientSession:  # pragma: no cover - test stub
        pass

    def _not_implemented(*args, **kwargs):  # pragma: no cover - stub helpers
        raise RuntimeError("aiohttp is required at runtime")

    stub.ClientError = ClientError
    stub.ClientResponseError = ClientResponseError
    stub.ClientSession = ClientSession
    stub.ClientTimeout = _not_implemented
    stub.TCPConnector = _not_implemented

    sys.modules["aiohttp"] = stub
