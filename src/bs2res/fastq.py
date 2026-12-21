"""
FASTQ lane merging for bs2res.

BaseSpace FASTQ files are named `<Sample>_S<n>[_L<lane>]_<R1|R2|I1|I2>_<chunk>.fastq.gz`.
The lane files of one read are joined into `<sample>_R1.fastq.gz` /
`<sample>_R2.fastq.gz` by concatenating the gzip bytes: concatenated gzip
members are a valid gzip file, so nothing is decompressed or recompressed.

The bytes are streamed from BaseSpace straight into an S3 multipart upload, so
the copy job needs no local disk whatever the run size. While streaming, the
reads can be counted (multi-member gzip decompression) so R1 and R2 can be
checked against each other before the result is recorded.
"""
from __future__ import annotations

import re
import zlib
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional

FASTQ_RX = re.compile(
    r"^(?P<sample>.+?)_S(?P<snum>\d+)(?:_L(?P<lane>\d{3}))?_(?P<read>R[123]|I[12])_(?P<chunk>\d{3})\.(?:fastq|fq)\.gz$",
    re.IGNORECASE,
)
DEFAULT_READS = ("R1", "R2")
MIN_PART = 5 * 1024 * 1024          # S3 minimum for every part but the last
DEFAULT_PART = 64 * 1024 * 1024


def parse_fastq_name(name: str) -> Optional[Dict[str, Any]]:
    m = FASTQ_RX.match(name.rsplit("/", 1)[-1])
    if not m:
        return None
    return {
        "sample": m.group("sample"),
        "snum": int(m.group("snum")),
        "lane": int(m.group("lane")) if m.group("lane") else 0,
        "read": m.group("read").upper(),
        "chunk": int(m.group("chunk")),
    }


def sanitize(name: str) -> str:
    """Safe in an S3 key segment and a file name: no '/', '=', spaces, etc."""
    out = re.sub(r"[^A-Za-z0-9._-]+", "_", str(name).strip()).strip("._")
    return out or "unnamed"


def merged_name(sample: str, read: str) -> str:
    return f"{sanitize(sample)}_{read}.fastq.gz"


def group_files(files: Iterable[Dict[str, Any]], reads: Iterable[str] = DEFAULT_READS) -> Dict[str, Dict[str, List[Dict[str, Any]]]]:
    """{sample: {read: [file, ...]}} with files in lane, then chunk order.

    Each file needs "name" and "sample" (the BaseSpace biosample the dataset
    belongs to). Files that don't follow the Illumina naming pattern, and reads
    not in `reads`, are left out. The same lane/chunk appearing twice for a
    sample (e.g. the same file listed by two datasets) is only used once.
    """
    reads = {r.upper() for r in reads}
    out: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
    seen = set()
    for f in files:
        info = parse_fastq_name(f["name"])
        if not info or info["read"] not in reads:
            continue
        sample = f.get("sample") or info["sample"]
        key = (sample, info["read"], info["lane"], info["chunk"], info["snum"])
        if key in seen:
            continue
        seen.add(key)
        out.setdefault(sample, {}).setdefault(info["read"], []).append({**f, **info, "sample": sample})
    for by_read in out.values():
        for lst in by_read.values():
            lst.sort(key=lambda x: (x["lane"], x["chunk"]))
    return out


class ReadCounter:
    """Counts FASTQ records in a stream of (possibly multi-member) gzip bytes."""

    def __init__(self):
        self._d = zlib.decompressobj(zlib.MAX_WBITS | 16)
        self.lines = 0
        self._tail_newline = True

    def feed(self, chunk: bytes) -> None:
        data = chunk
        while data:
            out = self._d.decompress(data)
            if out:
                self.lines += out.count(b"\n")
                self._tail_newline = out.endswith(b"\n")
            if self._d.eof:
                data = self._d.unused_data
                self._d = zlib.decompressobj(zlib.MAX_WBITS | 16)
            else:
                data = b""

    @property
    def reads(self) -> int:
        lines = self.lines + (0 if self._tail_newline else 1)
        return lines // 4


def stream_merge_to_s3(
    s3,
    bucket: str,
    key: str,
    sources: List[Dict[str, Any]],
    open_stream: Callable[[Dict[str, Any]], Iterator[bytes]],
    part_size: int = DEFAULT_PART,
    count_reads: bool = True,
) -> Dict[str, Any]:
    """Concatenate `sources` into one S3 object with a multipart upload.

    `open_stream(source)` yields the bytes of one source file. Returns
    {"bytes", "reads" (or None), "expected_bytes", "parts"}. The upload is
    aborted on any error, so a failed merge never leaves a partial object.
    """
    part_size = max(int(part_size), MIN_PART)
    counter = ReadCounter() if count_reads else None
    mpu = s3.create_multipart_upload(Bucket=bucket, Key=key, ContentType="application/gzip")
    upload_id = mpu["UploadId"]
    parts, buf, total = [], bytearray(), 0

    def flush(data: bytes):
        n = len(parts) + 1
        r = s3.upload_part(Bucket=bucket, Key=key, UploadId=upload_id, PartNumber=n, Body=bytes(data))
        parts.append({"ETag": r["ETag"], "PartNumber": n})

    try:
        for src in sources:
            got = 0
            for chunk in open_stream(src):
                if not chunk:
                    continue
                got += len(chunk)
                total += len(chunk)
                if counter:
                    counter.feed(chunk)
                buf.extend(chunk)
                while len(buf) >= part_size:
                    flush(buf[:part_size])
                    del buf[:part_size]
            size = src.get("size")
            if size is not None and int(size) != got:
                raise IOError(f"{src.get('name')}: received {got} bytes, expected {size}")
        if buf or not parts:
            flush(buf)
        s3.complete_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id,
                                     MultipartUpload={"Parts": parts})
    except BaseException:
        try:
            s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        finally:
            raise

    expected = sum(int(s["size"]) for s in sources if s.get("size") is not None)
    return {"bytes": total, "expected_bytes": expected, "reads": counter.reads if counter else None,
            "parts": len(parts)}
