import subprocess

import pytest

from mini_lakehouse import store

# Captured on 2026-12-05 from SeaweedFS 4.36 with
# `echo "<command>" | docker compose exec -T seaweedfs weed shell` (stdout; stderr was empty).

# fs.du /buckets/lakehouse: a folder prints one line, its total.
DU_SAMPLE = "block:57661\tlogical size:13342490922\t/buckets/lakehouse\n"
# fs.du /buckets/lakehouse/test_0064e624: smaller numbers are padded.
DU_PADDED_SAMPLE = "block: 154\tlogical size:    293535\t/buckets/lakehouse/test_0064e624\n"
# fs.du /buckets/lakehouse/no_such_folder_xyz: nothing at all.
DU_MISSING_SAMPLE = ""
# fs.du <table folder>/metadata/0000: a path that is no folder is a name prefix. fs.du prints a
# line for each file it matches and no total. (2 of the 7 lines.)
TABLE = "/buckets/lakehouse/test_0064e624/01a235a2-6fea-748d-b83d-23f4934fe6ad"
DU_PREFIX_SAMPLE = (
    f"block:   1\tlogical size:       467\t{TABLE}/metadata/"
    "00000-01a235a2-7012-7102-b69c-329f95ad5fe8.gz.metadata.json\n"
    f"block:   1\tlogical size:       744\t{TABLE}/metadata/"
    "00001-01a235a2-7048-71fa-94a2-dcdfa345b29a.gz.metadata.json\n"
)

# fs.ls /buckets/lakehouse (5 of its 122 lines)
LS_SAMPLE = """\
lakehouse_full
probe_34ec9165
test_0064e624
test_04832b06
warehouse
"""
# fs.ls -l /buckets/lakehouse (the same 5 entries, and the last line as printed)
LS_LONG_SAMPLE = """\
drwxrwx--x   0 root root      0 /buckets/lakehouse/lakehouse_full
drwxrwx--x   0 root root      0 /buckets/lakehouse/probe_34ec9165
drwxrwx--x   0 root root      0 /buckets/lakehouse/test_0064e624
drwxrwx--x   0 root root      0 /buckets/lakehouse/test_04832b06
drwxrwx--x   0 root root      0 /buckets/lakehouse/warehouse
total 122
"""
LS_NAMES = ["lakehouse_full", "probe_34ec9165", "test_0064e624", "test_04832b06", "warehouse"]
# fs.ls <table folder>, then exit, in a shell on a terminal (without -T): it prompts with "> "
# and echoes each command. Piped, as store.py runs it, it prints neither.
LS_TERMINAL_SAMPLE = f"> fs.ls {TABLE}\r\ndata\r\nmetadata\r\n> exit\r\n"

# fs.ls <table folder>/metadata/ (6 of its 22 lines)
METADATA_LS_SAMPLE = """\
00000-01a235a2-7012-7102-b69c-329f95ad5fe8.gz.metadata.json
00001-01a235a2-7048-71fa-94a2-dcdfa345b29a.gz.metadata.json
00006-01a235a3-0f18-774e-b0a2-c7c0acf85598.gz.metadata.json
00d8d431-fd11-4ed7-9543-49239baa2e9b-m0.avro
fdcaa20d-03a6-4a44-a8dc-1c1954906021-m0.avro
snap-2711074306906015536-4c6ecacb-89c3-480a-b45c-8be76d569156.avro
"""


def test_parse_du_reads_the_logical_size():
    assert store.parse_du(DU_SAMPLE) == 13342490922
    assert store.parse_du(DU_PADDED_SAMPLE) == 293535
    assert store.parse_du(DU_SAMPLE, "/buckets/lakehouse") == 13342490922


def test_parse_du_of_a_missing_folder_is_zero():
    assert store.parse_du(DU_MISSING_SAMPLE) == 0
    assert store.parse_du(DU_MISSING_SAMPLE, "/buckets/lakehouse/no_such_folder_xyz") == 0


def test_parse_du_of_a_path_counts_only_that_paths_line():
    assert store.parse_du(DU_PREFIX_SAMPLE) == 467 + 744
    assert store.parse_du(DU_PREFIX_SAMPLE, f"{TABLE}/metadata/0000") == 0


def test_parse_du_refuses_output_it_does_not_know():
    with pytest.raises(ValueError, match="fs.du"):
        store.parse_du("error: filer unreachable\n")


def test_parse_ls_returns_the_names():
    assert store.parse_ls(LS_SAMPLE) == LS_NAMES
    assert store.parse_ls(LS_LONG_SAMPLE) == LS_NAMES
    assert store.parse_ls(LS_TERMINAL_SAMPLE) == ["data", "metadata"]
    assert store.parse_ls("data/\nmetadata\n") == ["data", "metadata"]
    assert store.parse_ls("") == []


def test_filer_paths_and_s3_uris_map_both_ways():
    uri = "s3://lakehouse/w/t/data/a.parquet"
    assert store.to_filer_path(uri) == "/buckets/lakehouse/w/t/data/a.parquet"
    assert store.to_s3_uri(store.to_filer_path(uri)) == uri
    with pytest.raises(ValueError):
        store.to_filer_path("s3://other-bucket/w/t")
    with pytest.raises(ValueError):
        store.to_s3_uri("/buckets/other-bucket/w/t")


class FakeShell:
    """Stands in for subprocess.run: records each `weed shell` input, answers with fixed output."""

    def __init__(self, stdout="", stderr="", returncode=0):
        self.inputs = []
        self.stdout, self.stderr, self.returncode = stdout, stderr, returncode

    def __call__(self, command, **kwargs):
        assert command == ["docker", "compose", "exec", "-T", "seaweedfs", "weed", "shell"]
        self.inputs.append(kwargs["input"])
        self.timeout = kwargs.get("timeout")
        return subprocess.CompletedProcess(command, self.returncode, self.stdout, self.stderr)


def test_folder_sizes_asks_for_every_folder_in_one_shell(monkeypatch):
    shell = FakeShell(stdout=DU_SAMPLE + DU_PADDED_SAMPLE)
    monkeypatch.setattr(store.subprocess, "run", shell)
    missing = "/buckets/lakehouse/no_such_folder_xyz"
    assert store.folder_sizes(
        ["/buckets/lakehouse", "/buckets/lakehouse/test_0064e624", missing]
    ) == {
        "/buckets/lakehouse": 13342490922,
        "/buckets/lakehouse/test_0064e624": 293535,
        missing: 0,
    }
    assert shell.inputs == [
        f"fs.du /buckets/lakehouse\nfs.du /buckets/lakehouse/test_0064e624\nfs.du {missing}\n"
    ]
    assert store.folder_sizes([]) == {}
    assert len(shell.inputs) == 1  # no shell for no folder


def test_a_shell_that_hangs_is_stopped_and_raises(monkeypatch):
    shell = FakeShell(stdout=DU_PADDED_SAMPLE)
    monkeypatch.setattr(store.subprocess, "run", shell)
    store.folder_bytes("/buckets/lakehouse/test_0064e624")
    assert shell.timeout == 60

    def hang(command, **kwargs):
        raise subprocess.TimeoutExpired(command, kwargs["timeout"])

    monkeypatch.setattr(store.subprocess, "run", hang)
    with pytest.raises(store.StoreError, match="60 s"):
        store.folder_bytes("/buckets/lakehouse/w")


def test_folder_bytes_asks_fs_du_without_a_trailing_slash(monkeypatch):
    # With a trailing slash, fs.du prints 0 for a folder that holds files.
    shell = FakeShell(stdout=DU_PADDED_SAMPLE)
    monkeypatch.setattr(store.subprocess, "run", shell)
    assert store.folder_bytes("/buckets/lakehouse/test_0064e624/") == 293535
    assert shell.inputs == ["fs.du /buckets/lakehouse/test_0064e624\n"]


def test_entries_asks_fs_ls_with_a_trailing_slash(monkeypatch):
    # Without one, fs.ls of a missing folder lists the siblings whose names start with its name.
    shell = FakeShell(stdout="data\nmetadata\n")
    monkeypatch.setattr(store.subprocess, "run", shell)
    assert store.entries(TABLE) == ["data", "metadata"]
    assert shell.inputs == [f"fs.ls {TABLE}/\n"]


def test_metadata_files_are_full_paths_with_the_newest_last(monkeypatch):
    monkeypatch.setattr(store.subprocess, "run", FakeShell(stdout=METADATA_LS_SAMPLE))
    assert store.metadata_files(TABLE) == [
        f"{TABLE}/metadata/00000-01a235a2-7012-7102-b69c-329f95ad5fe8.gz.metadata.json",
        f"{TABLE}/metadata/00001-01a235a2-7048-71fa-94a2-dcdfa345b29a.gz.metadata.json",
        f"{TABLE}/metadata/00006-01a235a3-0f18-774e-b0a2-c7c0acf85598.gz.metadata.json",
    ]


def test_a_shell_error_raises_rather_than_reading_as_empty(monkeypatch):
    # weed shell exits 0 on an unknown command and says so only on stderr.
    monkeypatch.setattr(store.subprocess, "run", FakeShell(stderr="unknown command: fs.duu\n"))
    with pytest.raises(store.StoreError, match="unknown command"):
        store.folder_bytes("/buckets/lakehouse/w")
    monkeypatch.setattr(store.subprocess, "run", FakeShell(returncode=1, stderr="not running"))
    with pytest.raises(store.StoreError, match="not running"):
        store.entries("/buckets/lakehouse/w")


@pytest.mark.parametrize(
    "path", ["buckets/lakehouse/w", "/buckets/lakehouse/w\nfs.rm -r /", "/a b"]
)
def test_a_path_that_could_break_the_shell_line_is_refused(path):
    with pytest.raises(ValueError):
        store.folder_bytes(path)
