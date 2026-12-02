"""Download DuckDB's official libduckdb and write the ADBC manifest dbt loads it through.

Idempotent: does nothing when the manifest already passes check_driver.
"""

import hashlib
import platform
import shutil
import sys
import tarfile
import tempfile
import urllib.request
from pathlib import Path

from mini_lakehouse.dbt_runtime import DRIVER_DIR, MANIFEST_DIR, DriverMismatch, check_driver

VERSION = "2.0.1"
URL = f"https://github.com/duckdb/duckdb/releases/download/v{VERSION}/duckdb-shared-libs-linux-amd64.tar.gz"
SHA256 = "e25502612fed533a243b61f23a2a574daad030e7e88906222a5f0ab30d06769e"

MANIFEST = """\
# Written by scripts/setup_driver.py. ADBC driver manifest that makes dbt v2 load DuckDB's
# official {version} library instead of the DuckDB 1.5.4 build it downloads by itself.
# dbt looks for a driver named "duckdb" on ADBC_DRIVER_PATH before falling back to its own.
manifest_version = 1

name = 'DuckDB'
version = '{version}'
url = 'https://github.com/duckdb/duckdb/releases/tag/v{version}'

[Driver]
entrypoint = 'duckdb_adbc_init'

[Driver.shared]
linux_amd64 = '{library}'
"""


def main() -> int:
    if sys.platform != "linux" or platform.machine() not in ("x86_64", "AMD64"):
        print(
            f"setup_driver: only Linux x86-64 is supported, this is {sys.platform}/{platform.machine()}.",
            file=sys.stderr,
        )
        return 1
    try:
        check_driver()
    except DriverMismatch:
        pass
    else:
        print("DuckDB driver already set up")
        return 0

    with tempfile.TemporaryDirectory() as tmp:
        archive = Path(tmp) / "libduckdb.tar.gz"
        print(f"Downloading {URL}")
        with urllib.request.urlopen(URL, timeout=120) as response, archive.open("wb") as out:
            shutil.copyfileobj(response, out)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        if digest != SHA256:
            print(
                f"setup_driver: SHA-256 mismatch, got {digest}, expected {SHA256}", file=sys.stderr
            )
            return 1
        target = DRIVER_DIR / f"libduckdb-{VERSION}"
        target.mkdir(parents=True, exist_ok=True)
        with tarfile.open(archive) as tar:
            member = next(
                (m for m in tar.getmembers() if Path(m.name).name == "libduckdb.so"), None
            )
            if member is None or not member.isfile():
                print("setup_driver: libduckdb.so not found in the archive", file=sys.stderr)
                return 1
            source = tar.extractfile(member)
            with (target / "libduckdb.so").open("wb") as out:
                shutil.copyfileobj(source, out)

    library = target / "libduckdb.so"
    MANIFEST_DIR.mkdir(parents=True, exist_ok=True)
    (MANIFEST_DIR / "duckdb.toml").write_text(MANIFEST.format(version=VERSION, library=library))
    check_driver()
    print(f"DuckDB driver {VERSION} ready at {library}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
