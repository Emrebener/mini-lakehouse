"""Reads of SeaweedFS's filer, through `weed shell` in the Compose service `seaweedfs`.

Only reads: `fs.du` for sizes and `fs.ls` for listings, as docs/operations.md runs them. No
storage key is used. The filer shows the bucket `lakehouse` as the folder BUCKET_ROOT, so a
table's location `s3://lakehouse/<key>` is the filer path `/buckets/lakehouse/<key>`.
"""

import re
import subprocess
from collections.abc import Iterable

from mini_lakehouse.settings import REPO_ROOT

BUCKET = "lakehouse"
BUCKET_ROOT = f"/buckets/{BUCKET}"
S3_ROOT = f"s3://{BUCKET}"
SHELL = ["docker", "compose", "exec", "-T", "seaweedfs", "weed", "shell"]
# A shell call that takes longer than this is stopped: a hung filer must not hang a wait loop.
SHELL_TIMEOUT_SECONDS = 60
# One line of fs.du: blocks, logical size in bytes, path. Numbers are padded with spaces to a
# minimum width, so a large one has none before it.
DU_LINE = re.compile(r"block:\s*\d+\tlogical size:\s*(\d+)\t(.*)")
# On a terminal the shell prompts with "> " and echoes each command; piped, it does neither.
PROMPT = ">"


class StoreError(RuntimeError):
    """`weed shell` failed, or could not be started."""


def to_filer_path(s3_uri: str) -> str:
    if not s3_uri.startswith(f"{S3_ROOT}/"):
        raise ValueError(f"Not in the bucket {BUCKET}: {s3_uri}")
    return BUCKET_ROOT + s3_uri.removeprefix(S3_ROOT)


def to_s3_uri(filer_path: str) -> str:
    if not filer_path.startswith(f"{BUCKET_ROOT}/"):
        raise ValueError(f"Not under {BUCKET_ROOT}: {filer_path}")
    return S3_ROOT + filer_path.removeprefix(BUCKET_ROOT)


def parse_du(output: str, path: str | None = None) -> int:
    """The logical size in bytes that `fs.du` printed: of every line, or of `path`'s line only.

    For a folder, fs.du prints one line, its total. For a path that is not a folder it takes the
    path's last part as a name prefix and prints a line for each file whose name starts with it,
    and no total; a path that matches nothing prints nothing. So `path`'s own line is missing
    when there is no folder (or file) `path`, and its size is then 0.
    """
    total = 0
    for line in output.splitlines():
        if not line.strip():
            continue
        match = DU_LINE.fullmatch(line)
        if match is None:
            raise ValueError(f"Unexpected line from fs.du: {line!r}")
        if path is None or match.group(2) == path:
            total += int(match.group(1))
    return total


def parse_ls(output: str) -> list[str]:
    """The entry names in `fs.ls` output, plain or `-l` (full paths, and a total at the end)."""
    names = []
    for line in output.splitlines():
        line = line.strip()
        if not line or line.startswith(PROMPT) or re.fullmatch(r"total \d+", line):
            continue
        names.append(line.rstrip("/").rsplit("/", 1)[-1])
    return names


def weed(command: str) -> str:
    """Run a command in SeaweedFS's shell, or several, one per line; return what it printed.

    The shell exits 0 even on an unknown command, and reports its errors on stderr, so anything
    on stderr counts as a failure.
    """
    lines = command.splitlines()
    label = lines[0] + (f" (and {len(lines) - 1} more)" if len(lines) > 1 else "")
    try:
        completed = subprocess.run(
            SHELL,
            input=command + "\n",
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
            timeout=SHELL_TIMEOUT_SECONDS,
        )
    except FileNotFoundError as err:
        raise StoreError("No `docker` command: the filer is read through Docker Compose.") from err
    except subprocess.TimeoutExpired as err:
        raise StoreError(
            f"SeaweedFS's shell did not finish `{label}` in {SHELL_TIMEOUT_SECONDS} s."
        ) from err
    if completed.returncode != 0:
        raise StoreError(
            f"Could not run `{label}` in SeaweedFS's shell (exit {completed.returncode}): "
            f"{completed.stderr.strip()} Are the services running? Try `make up`."
        )
    if completed.stderr.strip():
        raise StoreError(f"`{label}` in SeaweedFS's shell failed: {completed.stderr.strip()}")
    return completed.stdout


def _plain(path: str) -> str:
    """`path` without a trailing slash; ValueError unless it is absolute and has no whitespace.

    The path goes into a line of the shell's input, where a newline would start a second command.
    """
    folder = path.rstrip("/")
    if not folder.startswith("/") or any(c.isspace() for c in folder):
        raise ValueError(f"Not a plain absolute filer path: {path!r}")
    return folder


def folder_sizes(paths: Iterable[str]) -> dict[str, int]:
    """The bytes under each folder of `paths` (0 if there is no such folder), in one shell call.

    Asked without a trailing slash: with one, fs.du prints 0 for a folder that holds files.
    """
    folders = {path: _plain(path) for path in paths}
    if not folders:
        return {}
    output = weed("\n".join(f"fs.du {folder}" for folder in folders.values()))
    return {path: parse_du(output, folder) for path, folder in folders.items()}


def folder_bytes(path: str) -> int:
    """The bytes under the folder `path`; 0 if there is no such folder."""
    return folder_sizes([path])[path]


def entries(path: str) -> list[str]:
    """The names in the folder `path`; none if there is no such folder.

    Asked with a trailing slash: without one, fs.ls of a missing folder lists the siblings whose
    names start with its name.
    """
    return parse_ls(weed(f"fs.ls {_plain(path)}/"))


def metadata_files(table_folder: str) -> list[str]:
    """The full filer paths of a table folder's `*.metadata.json`, the newest last.

    Each name starts with the table's metadata version, zero-padded
    (`00006-<uuid>.gz.metadata.json`), so sorting by name puts them in the order written.
    """
    folder = f"{_plain(table_folder)}/metadata"
    return sorted(f"{folder}/{name}" for name in entries(folder) if name.endswith(".metadata.json"))
