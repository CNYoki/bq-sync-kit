# -*- coding: utf-8 -*-
from __future__ import annotations

from datetime import date
import gzip
import os
import time

import pytest

from bq_sync_kit.config import build_settings
from bq_sync_kit.discovery import discover_files, move_to_archive


def build_job(base_document, **job_overrides):
    base_document["projects"][0]["jobs"][0].update(job_overrides)
    return build_settings(base_document).projects[0].jobs[0]


def write(path, content="{}\n"):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return path


def test_only_files_before_today_are_picked(tmp_path, base_document):
    write(tmp_path / "data" / "events_2026-08-18.jsonl")
    write(tmp_path / "data" / "events_2026-08-19.jsonl")
    write(tmp_path / "data" / "events_2026-08-20.jsonl")

    job = build_job(base_document, source_glob="data/events_*.jsonl")
    found = discover_files(job, today=date(2026, 8, 20))

    assert [item.path.name for item in found] == [
        "events_2026-08-18.jsonl",
        "events_2026-08-19.jsonl",
    ]
    assert found[0].segment_date == date(2026, 8, 18)


def test_undated_and_empty_files_are_skipped(tmp_path, base_document):
    write(tmp_path / "data" / "events_2026-08-18.jsonl")
    write(tmp_path / "data" / "events_no_date.jsonl")
    write(tmp_path / "data" / "events_2026-08-17.jsonl", content="")

    job = build_job(base_document, source_glob="data/events_*.jsonl")
    found = discover_files(job, today=date(2026, 8, 20))

    assert [item.path.name for item in found] == ["events_2026-08-18.jsonl"]


def test_date_from_directory_name(tmp_path, base_document):
    write(tmp_path / "out-20260708" / "out_00000.jsonl")
    write(tmp_path / "out-20260721" / "out_00000.jsonl")

    job = build_job(
        base_document,
        source_glob="out-*/out_*.jsonl",
        date_source="path",
        date_pattern=r"out-(\d{8})/",
        date_format="%Y%m%d",
    )
    found = discover_files(job, today=date(2026, 8, 20))

    assert [item.segment_date for item in found] == [
        date(2026, 7, 8),
        date(2026, 7, 21),
    ]


def test_date_from_mtime(tmp_path, base_document):
    path = write(tmp_path / "data" / "anything.jsonl")
    old = time.time() - 3 * 86400
    os.utime(path, (old, old))

    job = build_job(
        base_document, source_glob="data/*.jsonl", date_source="mtime"
    )
    found = discover_files(job, today=date.today())

    assert len(found) == 1
    assert found[0].segment_date < date.today()


def test_archived_files_are_not_rediscovered(tmp_path, base_document):
    write(tmp_path / "data" / "events_2026-08-18.jsonl")
    write(tmp_path / "data" / "archive" / "events_2026-08-01.jsonl")

    job = build_job(
        base_document,
        source_globs=["data/**/*.jsonl"],
        recursive=True,
        archive_dir="data/archive",
    )
    found = discover_files(job, today=date(2026, 8, 20))

    assert [item.path.name for item in found] == ["events_2026-08-18.jsonl"]


def test_overlapping_globs_are_deduplicated(tmp_path, base_document):
    write(tmp_path / "data" / "events_2026-08-18.jsonl")

    job = build_job(
        base_document,
        source_globs=["data/*.jsonl", "data/events_*.jsonl"],
    )
    assert len(discover_files(job, today=date(2026, 8, 20))) == 1


def test_archive_dir_equal_to_source_dir_is_rejected(tmp_path, base_document):
    write(tmp_path / "data" / "events_2026-08-18.jsonl")
    job = build_job(base_document, source_glob="data/*.jsonl", archive_dir="data")

    with pytest.raises(ValueError, match="archive_dir"):
        discover_files(job, today=date(2026, 8, 20))


def test_move_to_archive_keeps_both_files_on_name_clash(tmp_path):
    source = write(tmp_path / "data" / "events_2026-08-18.jsonl", "a\n")
    archive = tmp_path / "archive"
    archive.mkdir()
    (archive / "events_2026-08-18.jsonl").write_text("b\n", encoding="utf-8")

    moved = move_to_archive(source, archive_dir=str(archive), root=tmp_path)

    assert moved.parent == archive.resolve()
    assert moved.name != "events_2026-08-18.jsonl"
    assert moved.read_text(encoding="utf-8") == "a\n"
    assert (archive / "events_2026-08-18.jsonl").read_text(
        encoding="utf-8"
    ) == "b\n"
    assert not source.exists()


def test_move_to_archive_with_date_layout(tmp_path):
    source = write(tmp_path / "data" / "events_2026-08-18.jsonl")

    moved = move_to_archive(
        source,
        archive_dir="archive",
        root=tmp_path,
        keep_date_subdir=True,
        segment_date=date(2026, 8, 18),
    )

    assert moved.parent == (tmp_path / "archive" / "2026-08-18").resolve()


def test_move_to_archive_compresses_to_gz(tmp_path):
    source = write(tmp_path / "data" / "events_2026-08-18.jsonl", '{"a":1}\n')
    source.chmod(0o644)

    moved = move_to_archive(
        source, archive_dir="archive", root=tmp_path, compress=True
    )

    assert moved.name == "events_2026-08-18.jsonl.gz"
    assert gzip.decompress(moved.read_bytes()) == b'{"a":1}\n'
    assert not source.exists()
    # 权限跟着源文件走，不是 mkstemp 的 0600。
    assert moved.stat().st_mode & 0o777 == 0o644
    # 临时文件没留下。
    assert [p.name for p in moved.parent.iterdir()] == [moved.name]


def test_compressed_archive_keeps_both_files_on_name_clash(tmp_path):
    source = write(tmp_path / "data" / "events_2026-08-18.jsonl", "a\n")
    archive = tmp_path / "archive"
    archive.mkdir()
    (archive / "events_2026-08-18.jsonl.gz").write_bytes(gzip.compress(b"b\n"))

    moved = move_to_archive(
        source, archive_dir=str(archive), root=tmp_path, compress=True
    )

    assert moved.name.startswith("events_2026-08-18_")
    assert moved.name.endswith(".jsonl.gz")
    assert gzip.decompress(moved.read_bytes()) == b"a\n"
    assert gzip.decompress(
        (archive / "events_2026-08-18.jsonl.gz").read_bytes()
    ) == b"b\n"


def test_already_gzipped_source_is_not_compressed_again(tmp_path):
    source = tmp_path / "data" / "events_2026-08-18.jsonl.gz"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(gzip.compress(b'{"a":1}\n'))

    moved = move_to_archive(
        source, archive_dir="archive", root=tmp_path, compress=True
    )

    assert moved.name == "events_2026-08-18.jsonl.gz"
    assert gzip.decompress(moved.read_bytes()) == b'{"a":1}\n'


def test_failed_compression_leaves_source_in_place(tmp_path, monkeypatch):
    source = write(tmp_path / "data" / "events_2026-08-18.jsonl", "a\n")

    def explode(*args, **kwargs):
        raise OSError("磁盘满了")

    monkeypatch.setattr("bq_sync_kit.discovery.shutil.copyfileobj", explode)

    with pytest.raises(OSError):
        move_to_archive(
            source, archive_dir="archive", root=tmp_path, compress=True
        )

    assert source.read_text(encoding="utf-8") == "a\n"
    assert list((tmp_path / "archive").iterdir()) == []


def test_archive_refuses_a_source_that_changed_after_upload(tmp_path):
    """上传时 2 字节、归档时已经变成 4 字节：归档里装的不是进仓的那一份。"""
    source = write(tmp_path / "data" / "events_2026-08-18.jsonl", "a\nb\n")

    with pytest.raises(RuntimeError, match="上传后发生了变化"):
        move_to_archive(
            source,
            archive_dir="archive",
            root=tmp_path,
            expected_size=2,
            compress=True,
        )

    assert source.read_text(encoding="utf-8") == "a\nb\n"
    assert not (tmp_path / "archive").exists() or not any(
        (tmp_path / "archive").iterdir()
    )


def test_archive_keeps_the_source_when_it_changes_while_compressing(
    tmp_path, monkeypatch
):
    """压缩读完之后、删源文件之前又写进来的行，删了就两边都没有了。"""
    import bq_sync_kit.discovery as discovery

    source = write(tmp_path / "data" / "events_2026-08-18.jsonl", "a\n")
    real_gzip_to = discovery.gzip_to

    def gzip_then_append(src, dst):
        real_gzip_to(src, dst)
        with src.open("a", encoding="utf-8") as handle:
            handle.write("late\n")
        os.utime(src, ns=(time.time_ns(), time.time_ns() + 1_000_000))

    monkeypatch.setattr(discovery, "gzip_to", gzip_then_append)

    with pytest.raises(RuntimeError, match="归档期间源文件发生了变化"):
        move_to_archive(
            source, archive_dir="archive", root=tmp_path, compress=True
        )

    assert source.read_text(encoding="utf-8") == "a\nlate\n"
    assert list((tmp_path / "archive").iterdir()) == []


def test_compressed_archive_fsyncs_both_directories(tmp_path, monkeypatch):
    """改名和删除都要落盘：源目录和归档目录常在两块盘上。"""
    import bq_sync_kit.discovery as discovery

    synced = []
    monkeypatch.setattr(discovery, "fsync_directory", synced.append)
    source = write(tmp_path / "data" / "events_2026-08-18.jsonl", "a\n")

    moved = move_to_archive(
        source, archive_dir="archive", root=tmp_path, compress=True
    )

    assert synced == [moved.parent, source.parent.resolve()]


def test_archive_reuses_an_identical_copy_instead_of_adding_another(tmp_path):
    """上一轮归档写好了、删源文件却失败了：这一轮不该再存一个带摘要的副本。"""
    source = write(tmp_path / "data" / "events_2026-08-18.jsonl", "a\n")
    archive = tmp_path / "archive"
    archive.mkdir()
    existing = archive / "events_2026-08-18.jsonl.gz"
    existing.write_bytes(gzip.compress(b"a\n"))

    moved = move_to_archive(
        source, archive_dir=str(archive), root=tmp_path, compress=True
    )

    assert moved == existing.resolve()
    assert not source.exists()
    assert [p.name for p in archive.iterdir()] == ["events_2026-08-18.jsonl.gz"]


def test_archive_does_not_reuse_a_truncated_copy(tmp_path):
    source = write(tmp_path / "data" / "events_2026-08-18.jsonl", "a\nb\n")
    archive = tmp_path / "archive"
    archive.mkdir()
    (archive / "events_2026-08-18.jsonl.gz").write_bytes(
        gzip.compress(b"a\nb\n")[:-6]
    )

    moved = move_to_archive(
        source, archive_dir=str(archive), root=tmp_path, compress=True
    )

    assert moved.name != "events_2026-08-18.jsonl.gz"
    assert gzip.decompress(moved.read_bytes()) == b"a\nb\n"
