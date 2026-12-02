import json
import urllib.request

from mini_lakehouse.settings import REPO_ROOT

MANAGEMENT_URL = "http://127.0.0.1:8181"


def management(path: str, method: str = "GET", body: dict | None = None) -> dict | None:
    """Call Lakekeeper's management API; returns the parsed JSON body, or None if empty."""
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        MANAGEMENT_URL + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        payload = response.read()
    return json.loads(payload) if payload else None


def store_credentials() -> tuple[str, str]:
    """The object-store key pair from .env: (access key, secret key)."""
    values = {}
    for line in (REPO_ROOT / ".env").read_text().splitlines():
        if line and not line.startswith("#"):
            name, _, value = line.partition("=")
            values[name] = value
    return values["SEAWEED_ACCESS_KEY"], values["SEAWEED_SECRET_KEY"]
