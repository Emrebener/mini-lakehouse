import os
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
