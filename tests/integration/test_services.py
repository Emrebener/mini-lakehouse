import json
import subprocess

import pytest

from mini_lakehouse.settings import REPO_ROOT

from .conftest import management

pytestmark = pytest.mark.integration


def test_catalog_is_bootstrapped():
    info = management("/management/v1/info")
    assert info["bootstrapped"] is True
    assert info["version"] == "0.15.1"


def test_warehouse_profile():
    [wh] = [
        w for w in management("/management/v1/warehouse")["warehouses"] if w["name"] == "lakehouse"
    ]
    profile = wh["storage-profile"]
    assert profile["sts-enabled"] is True
    assert profile["remote-signing-enabled"] is False
    assert profile["flavor"] == "s3-compat"
    assert profile["path-style-access"] is True
    assert profile["endpoint"].startswith("http://seaweedfs.localhost:8333")


def test_ports_bind_to_loopback_only():
    services = [
        json.loads(line)
        for line in subprocess.run(
            ["docker", "compose", "ps", "--format", "json"],
            capture_output=True,
            text=True,
            check=True,
            cwd=REPO_ROOT,
        ).stdout.splitlines()
    ]
    published = [p for s in services for p in s["Publishers"] if p["PublishedPort"]]
    assert published and all(p["URL"] in ("127.0.0.1", "::1") for p in published)


def test_up_twice_is_safe():
    subprocess.run(["make", "up"], check=True, cwd=REPO_ROOT)
    names = [w["name"] for w in management("/management/v1/warehouse")["warehouses"]]
    assert names.count("lakehouse") == 1
