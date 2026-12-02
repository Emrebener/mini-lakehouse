import os
import shutil
import stat
import subprocess

from mini_lakehouse.settings import REPO_ROOT


def test_setup_env_keeps_existing_secrets(tmp_path):
    env_file = tmp_path / ".env"

    def run():
        subprocess.run(
            ["bash", str(REPO_ROOT / "scripts/setup_env.sh")],
            env={**os.environ, "ENV_FILE": str(env_file)},
            check=True,
        )

    run()
    first = env_file.read_text()
    assert {line.split("=")[0] for line in first.splitlines() if line} == {
        "POSTGRES_PASSWORD",
        "LAKEKEEPER_PG_ENCRYPTION_KEY",
        "SEAWEED_ACCESS_KEY",
        "SEAWEED_SECRET_KEY",
        "SEAWEED_STS_SIGNING_KEY",
    }
    run()
    assert env_file.read_text() == first
    assert stat.S_IMODE(env_file.stat().st_mode) == 0o600


def test_lakekeeper_setup_rejects_a_warehouse_name_it_cannot_quote():
    # The name goes into a grep pattern, a JSON body and a bucket prefix. Checked before any
    # request: the URL below is never contacted.
    result = subprocess.run(
        ["sh", str(REPO_ROOT / "scripts/lakekeeper_setup.sh"), 'x", "evil": "1'],
        env={**os.environ, "LAKEKEEPER_URL": "http://127.0.0.1:1"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 2
    assert "warehouse name must be" in result.stderr


def test_setup_env_needs_openssl_and_writes_nothing_without_it(tmp_path):
    # Without openssl, `$(openssl rand ...)` would leave every secret empty, and the next run
    # would keep that file.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for tool in ("cat", "chmod"):
        (bin_dir / tool).symlink_to(shutil.which(tool))
    env_file = tmp_path / ".env"
    result = subprocess.run(
        [shutil.which("bash"), str(REPO_ROOT / "scripts/setup_env.sh")],
        env={"PATH": str(bin_dir), "ENV_FILE": str(env_file)},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
    assert "openssl" in result.stderr
    assert not env_file.exists()
