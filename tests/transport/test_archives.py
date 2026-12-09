"""Tests for safe archive handling and atomic decompression."""

import bz2
import gzip
import io
import tarfile
import zipfile

import pytest

from door.core import DataContentError
from door.transport import decompress_bz2, decompress_gzip, safe_extract_tar, safe_extract_zip


def test_safe_extract_tar_accepts_regular_members(tmp_path):
    archive_path = tmp_path / "data.tar"
    payload = b"content"
    with tarfile.open(archive_path, "w") as archive:
        member = tarfile.TarInfo("nested/data.txt")
        member.size = len(payload)
        archive.addfile(member, io.BytesIO(payload))

    extracted = safe_extract_tar(archive_path, tmp_path / "out")

    assert extracted == (tmp_path / "out" / "nested/data.txt",)
    assert extracted[0].read_bytes() == payload


def test_safe_extract_tar_rejects_path_traversal(tmp_path):
    archive_path = tmp_path / "unsafe.tar"
    with tarfile.open(archive_path, "w") as archive:
        member = tarfile.TarInfo("../escape.txt")
        member.size = 1
        archive.addfile(member, io.BytesIO(b"x"))

    with pytest.raises(DataContentError, match="escapes destination"):
        safe_extract_tar(archive_path, tmp_path / "out")

    assert not (tmp_path / "escape.txt").exists()


def test_safe_extract_zip_rejects_path_traversal(tmp_path):
    archive_path = tmp_path / "unsafe.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("../escape.txt", "x")

    with pytest.raises(DataContentError, match="escapes destination"):
        safe_extract_zip(archive_path, tmp_path / "out")


@pytest.mark.parametrize(
    ("suffix", "writer", "decompressor"),
    [(".gz", gzip.open, decompress_gzip), (".bz2", bz2.open, decompress_bz2)],
)
def test_decompression_is_atomic(tmp_path, suffix, writer, decompressor):
    source = tmp_path / f"data.txt{suffix}"
    with writer(source, "wb") as stream:
        stream.write(b"content")

    destination = decompressor(source)

    assert destination == tmp_path / "data.txt"
    assert destination.read_bytes() == b"content"
    assert not (tmp_path / ".data.txt.part").exists()
