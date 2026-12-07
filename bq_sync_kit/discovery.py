# -*- coding: utf-8 -*-
"""发现待同步文件，以及同步完成后的归档搬移。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
import glob as globlib
import gzip
import hashlib
import logging
import os
from pathlib import Path
import re
import shutil
import tempfile

from bq_sync_kit.config import SyncJob

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DiscoveredFile:
    path: Path
    segment_date: date
    size: int
    # 以下三项只有 producer 的 manifest 会填，普通 glob 发现留空。
    expected_rows: int | None = None
    target_table: str = ""
    cleanup_token: str = ""


@dataclass(frozen=True)
class FileDigest:
    sha256: str
    line_count: int


def digest_file(path: Path) -> FileDigest:
    """一遍读完，同时得到 sha256 和 JSONL 行数。

    行数用来和 producer 声明的 rows 对账；因为反正要为 sha256 读一次整个文件，
    顺手数换行不额外增加 IO。
    """
    digest = hashlib.sha256()
    newlines = 0
    last_byte = b""
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
            newlines += chunk.count(b"\n")
            last_byte = chunk[-1:]
    # 最后一行没有换行符时也算一行。
    if last_byte and last_byte != b"\n":
        newlines += 1
    return FileDigest(sha256=digest.hexdigest(), line_count=newlines)


def sha256_file(path: Path) -> str:
    return digest_file(path).sha256


def prefix_matches(path: Path, length: int, sha256: str) -> bool:
    """文件的前 length 个字节是否正好是摘要为 sha256 的那份内容，且以换行结尾。

    用来确认「已进仓的文件只是在末尾被追加了」：前缀一字不差、又停在行边界上，
    后面那一段才能单独当成新行上传。
    """
    digest = hashlib.sha256()
    remaining = length
    last_byte = b""
    with path.open("rb") as source:
        while remaining > 0:
            chunk = source.read(min(1024 * 1024, remaining))
            if not chunk:
                return False
            digest.update(chunk)
            remaining -= len(chunk)
            last_byte = chunk[-1:]
    return last_byte == b"\n" and digest.hexdigest() == sha256


def write_tail(path: Path, offset: int) -> Path:
    """把 path 从 offset 起的内容拷到一个临时文件里，返回它的路径（调用方负责删）。

    临时文件放在系统临时目录，不放在源目录，免得被下一轮的 glob 当成数据文件。
    """
    handle, raw_temp = tempfile.mkstemp(prefix=f"{path.stem}.tail.", suffix=path.suffix)
    try:
        with os.fdopen(handle, "wb") as target, path.open("rb") as source:
            source.seek(offset)
            shutil.copyfileobj(source, target, 1024 * 1024)
    except BaseException:
        Path(raw_temp).unlink(missing_ok=True)
        raise
    return Path(raw_temp)


def resolve_path(value: str, *, root: Path) -> Path:
    path = Path(value).expanduser()
    if not path.is_absolute():
        path = root / path
    return path


def archive_dir_for(job: SyncJob) -> Path | None:
    if not job.archive_dir:
        return None
    return resolve_path(job.archive_dir, root=job.root).resolve()


def extract_segment_date(path: Path, job: SyncJob) -> date | None:
    """按 date_source 从文件名 / 路径 / mtime 推断数据日期。"""
    if job.date_source == "mtime":
        return datetime.fromtimestamp(path.stat().st_mtime).date()

    haystack = path.name if job.date_source == "filename" else str(path)
    matched = re.search(job.date_pattern, haystack)
    if matched is None:
        return None
    raw = matched.group(1)
    try:
        return datetime.strptime(raw, job.date_format).date()
    except ValueError:
        logger.warning(
            "无法按 %s 解析日期 %r: %s", job.date_format, raw, path
        )
        return None


def discover_files(job: SyncJob, *, today: date) -> list[DiscoveredFile]:
    """返回数据日期早于 today 的文件（即“当前日期之前”的完整分段）。"""
    archive_path = archive_dir_for(job)
    files: dict[Path, DiscoveredFile] = {}

    for pattern in job.source_globs:
        resolved_pattern = resolve_path(pattern, root=job.root)
        if archive_path is not None:
            parent = resolved_pattern.parent
            if not globlib.has_magic(str(parent)):
                try:
                    same_dir = parent.resolve() == archive_path
                except OSError:
                    same_dir = False
                if same_dir:
                    raise ValueError(
                        f"{job.qualified_name}: archive_dir 不能与源文件目录相同"
                    )

        for raw_path in globlib.glob(
            str(resolved_pattern), recursive=job.recursive
        ):
            path = Path(raw_path).resolve()
            if path in files:
                continue
            if not path.is_file():
                continue
            if archive_path is not None and path.is_relative_to(archive_path):
                continue

            segment_date = extract_segment_date(path, job)
            if segment_date is None:
                logger.warning("跳过无法识别数据日期的文件: %s", path)
                continue
            if job.require_past_date and segment_date >= today:
                continue

            size = path.stat().st_size
            if size == 0 and job.skip_empty_files:
                logger.info("跳过空文件: %s", path)
                continue
            files[path] = DiscoveredFile(
                path=path, segment_date=segment_date, size=size
            )

    return sorted(
        files.values(), key=lambda item: (item.segment_date, str(item.path))
    )


def fsync_directory(path: Path) -> None:
    """让目录项（新建、改名、删除）落盘。

    文件内容 fsync 过了不代表它的名字也落盘了。源文件和归档常在两块盘上，
    断电后可能出现「源文件的删除生效了、归档的改名却丢了」，两份都没了。
    """
    handle = os.open(path, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


def gzip_to(source: Path, destination: Path) -> None:
    """把 source 压成 destination；先写临时文件再改名。

    中途崩掉只会在归档目录留下一个 .part，不会留下一个看着完整、其实截断的
    .gz——那种文件后面会被当成归档成功的结果。改名前 fsync 文件、改名后 fsync
    目录，是因为紧接着就要删源文件，这是整条链路上唯一不可逆的一步。
    """
    handle, raw_temp = tempfile.mkstemp(
        dir=destination.parent, prefix=f".{destination.name}.", suffix=".part"
    )
    temp = Path(raw_temp)
    try:
        with os.fdopen(handle, "wb") as raw:
            # filename 用源文件名，gunzip -N / zcat -l 看到的才是它而不是 .part。
            with gzip.GzipFile(
                filename=source.name, mode="wb", fileobj=raw
            ) as target, source.open("rb") as origin:
                shutil.copyfileobj(origin, target, 1024 * 1024)
            raw.flush()
            os.fsync(raw.fileno())
        # mkstemp 建出来的是 0600，不照搬源文件的权限和 mtime 的话，压缩归档
        # 和普通搬移留下的文件就不是一回事了。
        shutil.copystat(source, temp)
        os.replace(temp, destination)
    except BaseException:
        temp.unlink(missing_ok=True)
        raise
    fsync_directory(destination.parent)


def _archive_holds(candidate: Path, *, sha256: str, size: int, compressed: bool) -> bool:
    """candidate 里存的是否正好是这份内容（压缩归档按解压后的内容比）。

    先用便宜的长度比一遍（gzip 尾部 ISIZE 是原长度对 2^32 取模），对得上再
    完整算一遍 sha256，所以只有真可能是同一份时才会读整个文件。
    """
    try:
        if compressed:
            with candidate.open("rb") as handle:
                handle.seek(-4, os.SEEK_END)
                if int.from_bytes(handle.read(4), "little") != size & 0xFFFFFFFF:
                    return False
            digest = hashlib.sha256()
            with gzip.open(candidate, "rb") as handle:
                for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                    digest.update(chunk)
            return digest.hexdigest() == sha256
        if candidate.stat().st_size != size:
            return False
        return sha256_file(candidate) == sha256
    except (OSError, EOFError, gzip.BadGzipFile):
        # 截断、损坏或读不了的归档都不算「已经有这一份」。
        return False


def move_to_archive(
    path: Path,
    *,
    archive_dir: str,
    root: Path,
    file_sha256: str = "",
    expected_size: int | None = None,
    keep_date_subdir: bool = False,
    segment_date: date | None = None,
    compress: bool = False,
) -> Path:
    """把已同步的文件搬到归档目录，且不覆盖同名文件。

    expected_size 是上传时的文件大小。源文件在上传之后又变了的话，归档里装的
    就不是 BigQuery 收下的那一份，这时不归档、也不删源文件，直接报错。
    """
    source = path.resolve()
    destination_dir = resolve_path(archive_dir, root=root).resolve()
    if destination_dir == source.parent:
        raise ValueError("archive_dir 不能与源文件目录相同")
    if keep_date_subdir and segment_date is not None:
        destination_dir = destination_dir / segment_date.isoformat()

    before = source.stat()
    if expected_size is not None and before.st_size != expected_size:
        raise RuntimeError(
            f"源文件在上传后发生了变化，拒绝归档: {source} "
            f"上传时 {expected_size} 字节，现在 {before.st_size} 字节"
        )

    # 已经是 .gz 的文件不再套一层。
    compress = compress and source.suffix != ".gz"
    suffix = source.suffix + ".gz" if compress else source.suffix

    destination_dir.mkdir(parents=True, exist_ok=True)
    destination: Path | None = None
    sha256 = file_sha256
    for candidate in _candidate_names(
        source.stem, lambda: sha256[:12], suffix, destination_dir
    ):
        if not candidate.exists():
            destination = candidate
            break
        # 只有撞名时才需要摘要（比对内容、生成带摘要的名字）。
        sha256 = sha256 or sha256_file(source)
        if _archive_holds(
            candidate, sha256=sha256, size=before.st_size, compressed=compress
        ):
            # 上一轮归档已经写好、只是删源文件失败了：复用那一份，不再多存一个
            # 带摘要后缀的副本。
            logger.info("归档里已有相同内容，直接删除源文件: %s -> %s", source, candidate)
            source.unlink()
            fsync_directory(source.parent)
            return candidate.resolve()
    assert destination is not None

    if compress:
        gzip_to(source, destination)
        after = source.stat()
        if (after.st_size, after.st_mtime_ns) != (before.st_size, before.st_mtime_ns):
            # 压缩期间源文件又被写了：归档和源文件对不上，删掉归档、保留源文件。
            destination.unlink(missing_ok=True)
            fsync_directory(destination.parent)
            raise RuntimeError(f"归档期间源文件发生了变化，已保留源文件: {source}")
        source.unlink()
        fsync_directory(source.parent)
        return destination.resolve()

    moved = shutil.move(str(source), str(destination))
    return Path(moved).resolve()


def _candidate_names(stem: str, digest, suffix: str, directory: Path):
    """归档名的候选序列：原名、带摘要、带摘要加序号。

    digest 是个函数：原名没被占用时根本不需要摘要，也就不用为它读一遍文件。
    """
    yield directory / f"{stem}{suffix}"
    yield directory / f"{stem}_{digest()}{suffix}"
    sequence = 2
    while True:
        yield directory / f"{stem}_{digest()}_{sequence}{suffix}"
        sequence += 1
