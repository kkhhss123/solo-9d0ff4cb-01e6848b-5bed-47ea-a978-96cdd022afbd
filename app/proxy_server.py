"""Range-aware HTTP caching proxy (FastAPI).

Caching model
-------------
* Cache entries are keyed by ``(path, strong ETag)`` -- a new origin version
  never overwrites a cached one.
* Every entry stores the full representation length plus an ordered list of
  byte segments already fetched. A requested single-segment byte range is
  answered from cache when its whole interval is covered; otherwise only the
  missing sub-intervals are fetched upstream and merged in.
* Upstream range responses are strictly validated (status 206, matching strong
  ETag, exact ``Content-Range`` and body length). Anything inconsistent is
  refused and never cached; a version mismatch triggers one retry against the
  origin's current version, then a retryable 503.
* Slow upstream fills do not block requests whose interval is already fully
  cached: cache lookups happen under a short per-file lock and network fetches
  run without holding it. Identical in-flight fills are coalesced.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections import deque
from dataclasses import dataclass, field
from uuid import uuid4

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

UPSTREAM_BASE = os.environ.get("UPSTREAM_BASE", "http://origin:8080").rstrip("/")
HTTP_TIMEOUT = float(os.environ.get("UPSTREAM_TIMEOUT", "30"))
MAX_VERSIONS_PER_FILE = int(os.environ.get("MAX_VERSIONS_PER_FILE", "5"))
MAX_CACHE_BYTES = int(os.environ.get("MAX_CACHE_BYTES", str(16 * 1024 * 1024)))
MAX_VERSION_RETRIES = 2

app = FastAPI(title="Range caching proxy", version="1.0")


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------

class UpstreamError(Exception):
    """Upstream answered wrongly / unreachable -> mapped to a 5xx."""

    def __init__(self, status: int, detail: str, retry_after: int | None = None):
        super().__init__(detail)
        self.status = status
        self.detail = detail
        self.retry_after = retry_after


class VersionMismatch(Exception):
    """A fill came back for a different representation than requested."""

    def __init__(self, wanted: str, got: str | None):
        super().__init__(f"etag wanted {wanted} got {got}")
        self.wanted = wanted
        self.got = got


class FullRepresentation(Exception):
    """Upstream answered a range request with the whole new representation.

    Raised when the origin sends 200 (e.g. an If-Range mismatch); the caller
    validates and stores it under the response's current ETag.
    """

    def __init__(self, etag: str, body: bytes, ledger_id: str | None = None):
        super().__init__("origin returned full representation")
        self.etag = etag
        self.body = body
        # Id of the UsageLedger entry booked for this complete 200 reply.
        self.ledger_id = ledger_id


# ---------------------------------------------------------------------------
# Segment helpers
# ---------------------------------------------------------------------------

@dataclass
class Segment:
    start: int
    end: int  # inclusive
    data: bytes


def merge_segment(segments: list[Segment], start: int, end: int, data: bytes) -> None:
    """Insert [start, end] with *data* and merge overlapping/adjacent pieces."""
    segments.append(Segment(start, end, data))
    segments.sort(key=lambda s: s.start)
    merged: list[Segment] = []
    for seg in segments:
        if not merged or seg.start > merged[-1].end + 1:
            merged.append(Segment(seg.start, seg.end, seg.data))
            continue
        last = merged[-1]
        if seg.end <= last.end:
            continue  # fully contained; ETag equality makes bytes identical
        overlap = max(0, last.end - seg.start + 1)
        last.data = last.data + seg.data[overlap:]
        last.end = seg.end
    segments[:] = merged


def missing_intervals(segments: list[Segment], start: int, end: int) -> list[tuple[int, int]]:
    """Subtract cached segments from [start, end]; return uncovered pieces."""
    cur = start
    out: list[tuple[int, int]] = []
    for seg in segments:
        if seg.end < cur:
            continue
        if seg.start > cur:
            out.append((cur, min(seg.start - 1, end)))
        cur = max(cur, seg.end + 1)
        if cur > end:
            break
    if cur <= end:
        out.append((cur, end))
    return out


def read_covered(segments: list[Segment], start: int, end: int) -> bytes:
    """Read [start, end] which must be fully covered by *segments*."""
    parts: list[bytes] = []
    cur = start
    for seg in segments:
        if seg.end < cur:
            continue
        if seg.start > cur:
            raise RuntimeError(f"gap at {cur}; segment {seg.start}-{seg.end}")
        offset = cur - seg.start
        take = min(seg.end, end) - cur + 1
        parts.append(seg.data[offset:offset + take])
        cur += take
        if cur > end:
            break
    if cur <= end:
        raise RuntimeError(f"range {start}-{end} not fully covered")
    return b"".join(parts)


# Range parse outcomes:
#   ("ok", (start, end)) / ("bad", None) / ("unsatisfiable", None)
def parse_range_result(header: str, size: int) -> tuple[str, tuple[int, int] | None]:
    if not header.startswith("bytes="):
        return "bad", None
    spec = header[len("bytes="):].strip()
    if not spec or "," in spec:
        return "bad", None
    start_s, sep, end_s = spec.partition("-")
    if sep != "-":
        return "bad", None
    try:
        if start_s == "":
            suffix = int(end_s)
            if suffix <= 0:
                return "bad", None
            start = max(0, size - suffix)
            end = size - 1
        else:
            start = int(start_s)
            end = int(end_s) if end_s else size - 1
    except ValueError:
        return "bad", None
    if start < 0 or end < 0:
        return "bad", None
    if start >= size:
        return "unsatisfiable", None
    if start > end:
        return "bad", None
    return "ok", (start, min(end, size - 1))


def parse_content_range(value: str) -> tuple[int, int, int] | None:
    if not value or not value.startswith("bytes "):
        return None
    rng, _, total_s = value[len("bytes "):].partition("/")
    start_s, sep, end_s = rng.partition("-")
    if sep != "-" or not total_s.isdigit():
        return None
    try:
        return int(start_s), int(end_s), int(total_s)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# Cache structures
# ---------------------------------------------------------------------------

@dataclass
class VersionEntry:
    etag: str
    size: int
    content_type: str
    segments: list[Segment] = field(default_factory=list)
    last_access: float = field(default_factory=time.time)

    @property
    def cached_bytes(self) -> int:
        return sum(len(s.data) for s in self.segments)


class ProxyCache:
    def __init__(self) -> None:
        # path -> etag -> VersionEntry
        self._entries: dict[str, dict[str, VersionEntry]] = {}
        self._path_locks: dict[str, asyncio.Lock] = {}
        self._meta_lock = asyncio.Lock()
        # (path, etag, start, end) -> future of an in-flight upstream fill
        self._inflight: dict[tuple[str, str, int, int], asyncio.Future] = {}
        # Result payload (FullRepresentation) for finished in-flight fills.
        self._inflight_results: dict[tuple[str, str, int, int], object] = {}
        self._inflight_lock = asyncio.Lock()
        self.total_bytes = 0

    async def path_lock(self, path: str) -> asyncio.Lock:
        async with self._meta_lock:
            lock = self._path_locks.get(path)
            if lock is None:
                lock = asyncio.Lock()
                self._path_locks[path] = lock
            return lock

    def get(self, path: str, etag: str) -> VersionEntry | None:
        return self._entries.get(path, {}).get(etag)

    def create_or_touch(self, path: str, etag: str, size: int,
                        content_type: str) -> VersionEntry:
        bucket = self._entries.setdefault(path, {})
        entry = bucket.get(etag)
        if entry is None:
            entry = VersionEntry(etag=etag, size=size, content_type=content_type)
            bucket[etag] = entry
        entry.last_access = time.time()
        self._evict_versions(path)
        self._evict_bytes()
        return entry

    def store(self, path: str, entry: VersionEntry, start: int, end: int,
              data: bytes) -> None:
        before = entry.cached_bytes
        merge_segment(entry.segments, start, end, data)
        self.total_bytes += entry.cached_bytes - before
        entry.last_access = time.time()
        self._evict_bytes()

    def _evict_versions(self, path: str) -> None:
        bucket = self._entries.get(path) or {}
        while len(bucket) > MAX_VERSIONS_PER_FILE:
            oldest_etag = min(bucket, key=lambda e: bucket[e].last_access)
            victim = bucket.pop(oldest_etag)
            self.total_bytes -= victim.cached_bytes

    def _evict_bytes(self) -> None:
        while self.total_bytes > MAX_CACHE_BYTES:
            candidates = [(e.last_access, p, et)
                          for p, bucket in self._entries.items()
                          for et, e in bucket.items()]
            if not candidates:
                break
            _, path, etag = min(candidates)
            victim = self._entries[path].pop(etag)
            self.total_bytes -= victim.cached_bytes
            if not self._entries[path]:
                del self._entries[path]

    async def inflight_join(self, key: tuple[str, str, int, int]):
        """Return (future, cached_result, is_owner).

        The owner must perform the fetch and call ``inflight_finish``;
        waiters simply await the owner's future. A waiter that arrives just
        after the owner finished (the in-flight key is already gone) still
        reuses the owner's persisted result payload instead of starting a new
        upstream fetch.
        """
        async with self._inflight_lock:
            fut = self._inflight.get(key)
            if fut is not None:
                return fut, self._inflight_results.get(key), False
            completed = self._inflight_results.get(key)
            if completed is not None:
                done = asyncio.get_running_loop().create_future()
                done.set_result(None)
                return done, completed, False
            fut = asyncio.get_running_loop().create_future()
            self._inflight[key] = fut
            return fut, None, True

    async def inflight_finish(self, key: tuple[str, str, int, int],
                              exc: BaseException | None,
                              result: object = None) -> None:
        async with self._inflight_lock:
            fut = self._inflight.pop(key, None)
            if exc is None:
                self._inflight_results[key] = result
            else:
                self._inflight_results.pop(key, None)
        if fut is None:
            return
        if exc is not None:
            fut.set_exception(exc)
        else:
            fut.set_result(None)

    def snapshot(self) -> dict:
        out: dict[str, list[dict]] = {}
        for path, bucket in sorted(self._entries.items()):
            out[path] = []
            for etag, entry in sorted(bucket.items()):
                out[path].append({
                    "etag": etag,
                    "size": entry.size,
                    "cached_bytes": entry.cached_bytes,
                    "segments": [[s.start, s.end] for s in entry.segments],
                    "last_access": round(entry.last_access, 3),
                    "content_type": entry.content_type,
                })
        return {"total_bytes": self.total_bytes, "files": out}

    def clear(self) -> None:
        self._entries.clear()
        self.total_bytes = 0
        # In-flight fills keep their own futures/results; drop stale result
        # payloads so a later identical fill starts from an empty cache.
        self._inflight_results.clear()


# ---------------------------------------------------------------------------
# Whole-package (200 answer to a single Range GET) usage ledger
# ---------------------------------------------------------------------------

def union_length(intervals: list[tuple[int, int]]) -> int:
    """Total distinct bytes covered by the inclusive [start, end] intervals."""
    if not intervals:
        return 0
    ordered = sorted(intervals)
    total = 0
    cur_start, cur_end = ordered[0]
    for start, end in ordered[1:]:
        if start > cur_end + 1:
            total += cur_end - cur_start + 1
            cur_start, cur_end = start, end
        else:
            cur_end = max(cur_end, end)
    total += cur_end - cur_start + 1
    return total


@dataclass
class LedgerEntry:
    """One whole-package origin fetch triggered by a single Range GET.

    Lifecycle: ``reserved`` when the upstream GET is launched (so operators
    can see in-flight traffic), ``received`` once a complete validated 200
    body has arrived, then ``settled`` after every attached reader finishes.
    A fetch that errors or does not return a complete 200 is abandoned and
    never billed.  Used bytes are the union of the response intervals
    actually answered from this package (overlaps across waiters count once).
    """

    id: str
    path: str
    trigger_range: str  # the single Range header that triggered the fetch
    reserved_at: float
    etag: str | None = None
    size: int | None = None  # bytes received once the 200 is complete
    state: str = "reserved"  # reserved | received | settled | abandoned
    finished_readers: list[str] = field(default_factory=list)
    # reader id -> inclusive [start, end] answered for that reader (if chosen)
    usages: dict[str, tuple[int, int]] = field(default_factory=dict)
    pending_readers: int = 0
    settled_at: float | None = None

    @property
    def used_bytes(self) -> int:
        return union_length(list(self.usages.values()))

    def public(self) -> dict:
        size = self.size or 0
        out = {
            "id": self.id,
            "path": self.path,
            "state": self.state,
            "etag": self.etag,
            "trigger_range": self.trigger_range,
            "reserved_at": round(self.reserved_at, 3),
            "pending_readers": self.pending_readers,
            "received_bytes": size,
            "used_bytes": self.used_bytes,
            "unused_bytes": size - self.used_bytes,
            "usage_intervals": [[s, e] for s, e in sorted(self.usages.values())],
        }
        if self.settled_at is not None:
            out["settled_at"] = round(self.settled_at, 3)
        return out


class UsageLedger:
    """In-memory accounting of whole-package origin 200s.

    * A candidate entry is *reserved* when the Range-triggered upstream GET is
      launched. It is *received* (and billed) only when the reply is a
      complete, validated 200 whole representation; otherwise it is abandoned.
    * Every reader sharing a coalesced fill attaches to the same entry; only
      the package actually chosen to answer a reader receives its response
      interval.  Only successful 206 GET bodies count as usage.
    * Entries stay in ``pending`` until all attached readers finish; then the
      received/used/unused bytes are settled into the per-path history, which
      keeps the most recent ``SETTLED_HISTORY`` entries per archive path.
    """

    def __init__(self, history_size: int = 20) -> None:
        self._history_size = history_size
        self._lock = asyncio.Lock()
        self._entries: dict[str, LedgerEntry] = {}
        self._pending: dict[str, LedgerEntry] = {}
        self._settled: dict[str, "deque[LedgerEntry]"] = {}
        self._seq = 0

    async def reserve(self, path: str, trigger_range: str) -> str:
        """Create a reserved entry when the upstream whole-fetch starts."""
        async with self._lock:
            self._seq += 1
            entry_id = f"fp-{self._seq:08d}"
            entry = LedgerEntry(
                id=entry_id, path=path, trigger_range=trigger_range,
                reserved_at=time.time())
            self._entries[entry_id] = entry
            self._pending[entry_id] = entry
            return entry_id

    async def complete(self, entry_id: str, etag: str, size: int) -> None:
        """Fill in a reserved entry once a complete validated 200 arrives."""
        async with self._lock:
            entry = self._entries[entry_id]
            entry.etag, entry.size, entry.state = etag, size, "received"

    async def abandon(self, entry_id: str) -> None:
        """Drop a reserved fetch that did not yield a complete 200."""
        async with self._lock:
            entry = self._entries.get(entry_id)
            if entry is None or entry.state != "reserved":
                return
            entry.state = "abandoned"
            self._pending.pop(entry_id, None)

    async def attach(self, entry_id: str, reader_id: str) -> None:
        """Register a reader that received this package (owner or waiter)."""
        async with self._lock:
            entry = self._entries[entry_id]
            if reader_id in entry.finished_readers:
                return
            entry.pending_readers += 1
            if entry_id not in self._pending and entry.state != "settled":
                self._pending[entry_id] = entry
            entry.settled_at = None

    async def report(self, entry_id: str, reader_id: str,
                     response_interval: tuple[int, int] | None) -> None:
        """Mark a reader finished; record its interval only when chosen.

        ``response_interval`` is the inclusive [start, end] of a successful
        206 GET body answered from this exact package; ``None`` means the
        reader received the package but answered from another one / failed.
        Reserved/abandoned entries are ignored as they never became billable.
        """
        async with self._lock:
            entry = self._entries[entry_id]
            if entry.state not in ("received", "settled"):
                return
            if reader_id in entry.finished_readers:
                return
            entry.finished_readers.append(reader_id)
            entry.pending_readers = max(0, entry.pending_readers - 1)
            if response_interval is not None:
                entry.usages[reader_id] = response_interval
            if entry.pending_readers == 0 and entry.state == "received":
                entry.state = "settled"
                entry.settled_at = time.time()
                self._pending.pop(entry_id, None)
                history = self._settled.setdefault(entry.path, deque())
                history.append(entry)
                while len(history) > self._history_size:
                    history.popleft()

    async def query(self, path: str) -> dict:
        async with self._lock:
            pending = [e.public() for e in self._pending.values()
                       if e.path == path]
            pending.sort(key=lambda e: e["reserved_at"])
            settled = [e.public() for e in self._settled.get(path, deque())]
        return {
            "path": path,
            "pending": pending,
            "settled": list(reversed(settled)),  # most recent first
        }


CACHE = ProxyCache()
LEDGER = UsageLedger(history_size=20)
CLIENT: httpx.AsyncClient | None = None


@app.on_event("startup")
async def _startup() -> None:
    global CLIENT
    CLIENT = httpx.AsyncClient(timeout=HTTP_TIMEOUT, follow_redirects=True)


@app.on_event("shutdown")
async def _shutdown() -> None:
    if CLIENT is not None:
        await CLIENT.aclose()


# ---------------------------------------------------------------------------
# Upstream access
# ---------------------------------------------------------------------------

async def fetch_metadata(path: str) -> tuple[str, int, str]:
    """HEAD upstream; return (strong etag, length, content type)."""
    assert CLIENT is not None
    url = f"{UPSTREAM_BASE}{path}"
    try:
        resp = await CLIENT.head(url)
    except httpx.HTTPError as exc:
        raise UpstreamError(504, f"origin metadata request failed: {exc}", 1)
    if resp.status_code == 404:
        raise UpstreamError(404, "upstream file not found")
    if resp.status_code != 200:
        raise UpstreamError(502, f"origin metadata status {resp.status_code}", 1)
    etag = resp.headers.get("etag", "").strip()
    if not etag or etag.startswith(("W/", "w/")):
        raise UpstreamError(502, "origin did not provide a strong ETag", 1)
    cl = resp.headers.get("content-length")
    if cl is None or not cl.isdigit():
        raise UpstreamError(502, "origin did not provide Content-Length", 1)
    return etag, int(cl), resp.headers.get("content-type", "application/octet-stream")


async def fetch_range(path: str, etag: str, size: int,
                      start: int, end: int,
                      ledger_id: str) -> bytes:
    """Fetch one exact sub-range upstream and validate every byte of the reply.

    ``ledger_id`` is a reserved whole-package ledger entry for this Range GET.
    It is completed only when the origin answers with a complete, validated
    200 whole representation; every other outcome abandons the reservation.
    """
    assert CLIENT is not None
    url = f"{UPSTREAM_BASE}{path}"
    headers = {
        "Range": f"bytes={start}-{end}",
        "If-Range": etag,  # origin must send full new body instead of stale 206
    }
    try:
        resp = await CLIENT.get(url, headers=headers)
    except httpx.TimeoutException as exc:
        await LEDGER.abandon(ledger_id)
        raise UpstreamError(504, f"origin range fetch timed out: {exc}", 1)
    except httpx.HTTPError as exc:
        await LEDGER.abandon(ledger_id)
        raise UpstreamError(502, f"origin range fetch failed: {exc}", 1)

    if resp.status_code == 404:
        await LEDGER.abandon(ledger_id)
        raise UpstreamError(404, "upstream file not found")

    got_etag = resp.headers.get("etag", "").strip()
    if resp.status_code == 200:
        # RFC 7233: If-Range mismatch -> the whole current representation.
        if not got_etag or got_etag.startswith(("W/", "w/")):
            await LEDGER.abandon(ledger_id)
            raise UpstreamError(502, "origin 200 lacked a strong ETag", 1)
        cl = resp.headers.get("content-length")
        body = resp.content
        if cl is not None and cl.isdigit() and int(cl) != len(body):
            await LEDGER.abandon(ledger_id)
            raise UpstreamError(
                502, "origin 200 body length disagrees with Content-Length", 1)
        # A complete, validated 200 whole reply triggered by this Range GET is
        # billed as its own whole-package origin fetch.
        await LEDGER.complete(ledger_id, got_etag, len(body))
        raise FullRepresentation(got_etag, body, ledger_id=ledger_id)
    # Not a whole-package 200: the reservation never becomes a billable entry.
    await LEDGER.abandon(ledger_id)
    if got_etag != etag:
        # Representation changed underneath us with an unexpected status.
        raise VersionMismatch(etag, got_etag or None)
    if resp.status_code != 206:
        raise UpstreamError(502,
                            f"unexpected origin status {resp.status_code} for range", 1)

    cr = parse_content_range(resp.headers.get("content-range", ""))
    if cr is None:
        raise UpstreamError(502, "origin 206 lacked a valid Content-Range", 1)
    cr_start, cr_end, cr_total = cr
    if cr_total != size or (cr_start, cr_end) != (start, end):
        # Total length change means another representation -> version mismatch.
        if cr_total != size:
            raise VersionMismatch(etag, got_etag or None)
        raise UpstreamError(
            502,
            f"Content-Range {cr_start}-{cr_end}/{cr_total} does not match "
            f"requested {start}-{end}/{size}", 1)
    body = resp.content
    if len(body) != end - start + 1:
        raise UpstreamError(
            502,
            f"body length {len(body)} disagrees with Content-Range "
            f"{start}-{end}; refusing to cache", 1)
    return body


async def ensure_segment(path: str, entry: VersionEntry,
                         start: int, end: int,
                         reader_id: str) -> FullRepresentation | None:
    """Fetch [start, end] for entry's ETag, coalescing identical in-flight work.

    Returns a ``FullRepresentation`` when the origin answered with a whole new
    representation (version changed); otherwise the bytes are stored into
    *entry* and ``None`` is returned.  The owner reserves a whole-package
    ledger entry before the upstream GET (visible as pending while in
    flight); both the owner and every coalesced waiter attach to that entry.
    """
    key = (path, entry.etag, start, end)
    existing_future, existing_result, is_owner = await CACHE.inflight_join(key)
    if not is_owner:
        # Attach first so a reservation that completes while we wait never
        # settles before this reader is registered.
        if isinstance(existing_result, FullRepresentation) \
                and existing_result.ledger_id is not None:
            await LEDGER.attach(existing_result.ledger_id, reader_id)
        await existing_future  # exception propagates to waiters
        if isinstance(existing_result, FullRepresentation) \
                and existing_result.ledger_id is not None:
            await LEDGER.attach(existing_result.ledger_id, reader_id)
        return existing_result
    ledger_id = await LEDGER.reserve(path, f"bytes={start}-{end}")
    exc: BaseException | None = None
    full: FullRepresentation | None = None
    try:
        try:
            data = await fetch_range(
                path, entry.etag, entry.size, start, end, ledger_id)
        except FullRepresentation as fr:
            full = fr
            await LEDGER.attach(fr.ledger_id, reader_id)
        else:
            lock = await CACHE.path_lock(path)
            async with lock:
                CACHE.store(path, entry, start, end, data)
    except BaseException as e:  # noqa: BLE001 - forwarded to coalesced waiters
        exc = e
        raise
    finally:
        await CACHE.inflight_finish(key, exc, full)
    return full


async def store_full_representation(path: str, fr: FullRepresentation,
                                    content_type: str) -> VersionEntry:
    """Validate and cache a whole representation returned for a range call."""
    lock = await CACHE.path_lock(path)
    async with lock:
        entry = CACHE.create_or_touch(
            path, fr.etag, len(fr.body), content_type)
        if entry.size != len(fr.body):
            raise UpstreamError(
                502, "full representation length changed mid-response", 1)
        CACHE.store(path, entry, 0, entry.size - 1, fr.body)
        return entry


# ---------------------------------------------------------------------------
# Request handling
# ---------------------------------------------------------------------------

def error_response(exc: UpstreamError) -> JSONResponse:
    headers = {}
    if exc.retry_after is not None:
        headers["Retry-After"] = str(exc.retry_after)
    return JSONResponse({"detail": exc.detail}, status_code=exc.status,
                        headers=headers)


async def handle_ranged_get(path: str, range_header: str,
                            include_body: bool) -> Response:
    # One reader = one client read. Every whole-package 200 this read receives
    # (including coalesced waiters' shared packages and packages superseded by
    # a newer one within the same read) is settled when the read finishes.
    reader_id = f"r-{uuid4().hex[:12]}"
    attached: list[str] = []
    selected_id: str | None = None
    response_interval: tuple[int, int] | None = None
    answered_ok = False
    last_mismatch: VersionMismatch | None = None

    async def settle() -> None:
        # Settle after all reads of these packages are done; the client
        # response is only produced afterwards. Only a successful 206 GET body
        # counts as usage, attributed to the package actually chosen.
        chosen = response_interval if (answered_ok and include_body) else None
        for ledger_id in attached:
            await LEDGER.report(
                ledger_id, reader_id,
                chosen if ledger_id == selected_id else None)

    try:
        for attempt in range(MAX_VERSION_RETRIES):
            try:
                etag, size, content_type = await fetch_metadata(path)
            except UpstreamError as exc:
                return error_response(exc)

            lock = await CACHE.path_lock(path)
            async with lock:
                entry = CACHE.create_or_touch(path, etag, size, content_type)
                outcome, parsed = parse_range_result(range_header, size)
                if outcome == "bad":
                    return JSONResponse(
                        {"detail": "only a single syntactically valid byte range is supported"},
                        status_code=400)
                if outcome == "unsatisfiable":
                    return Response(
                        status_code=416,
                        headers={"Content-Range": f"bytes */{size}",
                                 "ETag": etag, "Accept-Ranges": "bytes"})
                assert parsed is not None
                start, end = parsed
                missing = missing_intervals(entry.segments, start, end)
                had_segments = bool(entry.segments)
                cache_state = "HIT" if not missing else ("PARTIAL" if had_segments else "MISS")

            if missing:
                try:
                    fills = await asyncio.gather(*[
                        ensure_segment(path, entry, s, e, reader_id)
                        for s, e in missing
                    ])
                except VersionMismatch as exc:
                    last_mismatch = exc
                    break  # retry with fresh metadata outside the per-file lock
                except UpstreamError as exc:
                    return error_response(exc)

                full_reprs = [f for f in fills if isinstance(f, FullRepresentation)]
                for fr in full_reprs:
                    if fr.ledger_id is not None and fr.ledger_id not in attached:
                        attached.append(fr.ledger_id)
                if full_reprs:
                    # Origin replaced the representation during a fill. Adopt
                    # the newest whole representation, cache it, and answer
                    # from it. Every coalesced waiter runs this block, so each
                    # one stores the shared whole package under its response
                    # ETag (storing an already complete entry is idempotent).
                    fr = full_reprs[-1]
                    try:
                        new_entry = await store_full_representation(
                            path, fr, content_type)
                    except UpstreamError as exc:
                        return error_response(exc)
                    if new_entry.etag != etag:
                        last_mismatch = VersionMismatch(etag, new_entry.etag)
                    etag, size = new_entry.etag, new_entry.size
                    entry = new_entry
                    # Re-parse the requested range against the new size.
                    outcome, parsed = parse_range_result(range_header, size)
                    if outcome != "ok" or parsed is None:
                        return error_response(UpstreamError(
                            503, "version changed and range no longer satisfiable; retry", 1))
                    start, end = parsed
                    cache_state = "MISS"
                    # The package actually chosen to answer this read.
                    selected_id = fr.ledger_id
                else:
                    # A coalesced waiter may have joined an in-flight fill
                    # whose owner already finished and stored the result
                    # (possibly a whole representation under a newer ETag).
                    # Only re-resolve when the origin version has moved on;
                    # an unchanged version means the bytes were stored into
                    # our own entry and the normal coverage check below runs.
                    etag_now, size_now, ct_now = await fetch_metadata(path)
                    content_type = ct_now
                    if etag_now != etag:
                        current = CACHE.get(path, etag_now)
                        outcome_now, parsed_now = parse_range_result(
                            range_header, size_now)
                        if (current is not None and outcome_now == "ok"
                                and parsed_now is not None
                                and not missing_intervals(
                                    current.segments, *parsed_now)):
                            etag, size, entry = etag_now, size_now, current
                            start, end = parsed_now
                            cache_state = "HIT"
                        else:
                            last_mismatch = VersionMismatch(etag, etag_now)
                            break  # retry against fresh metadata on the next loop

            async with lock:
                still_missing = missing_intervals(entry.segments, start, end)
                if still_missing:
                    return error_response(UpstreamError(
                        502, "range still incomplete after upstream fills", 1))
                body = read_covered(entry.segments, start, end)
                entry.last_access = time.time()

            response_interval = (start, end)
            answered_ok = True
            headers = {
                "ETag": etag,
                "Accept-Ranges": "bytes",
                "Content-Type": content_type,
                "Content-Range": f"bytes {start}-{end}/{size}",
                "Content-Length": str(end - start + 1),
                "X-Cache": cache_state,
            }
            return Response(content=body if include_body else b"",
                            status_code=206, headers=headers)

        # Retries exhausted: representation kept changing.
        return JSONResponse(
            {"detail": "origin version changed while filling range; retry",
             "wanted": last_mismatch.wanted if last_mismatch else None,
             "got": last_mismatch.got if last_mismatch else None},
            status_code=503, headers={"Retry-After": "1"})
    finally:
        await settle()


async def handle_full_get(path: str, include_body: bool) -> Response:
    try:
        etag, size, content_type = await fetch_metadata(path)
    except UpstreamError as exc:
        return error_response(exc)
    assert CLIENT is not None
    try:
        resp = await CLIENT.get(f"{UPSTREAM_BASE}{path}")
    except httpx.TimeoutException as exc:
        return error_response(UpstreamError(504, f"origin timed out: {exc}", 1))
    except httpx.HTTPError as exc:
        return error_response(UpstreamError(502, f"origin request failed: {exc}", 1))
    if resp.status_code == 404:
        return JSONResponse({"detail": "upstream file not found"}, status_code=404)
    if resp.status_code != 200:
        return error_response(UpstreamError(502,
                            f"unexpected origin status {resp.status_code}", 1))
    got_etag = resp.headers.get("etag", "").strip()
    if not got_etag or got_etag.startswith(("W/", "w/")):
        return error_response(UpstreamError(502, "origin lacked a strong ETag", 1))
    if len(resp.content) != size:
        return error_response(UpstreamError(
            502, "origin full-body length disagrees with Content-Length", 1))
    lock = await CACHE.path_lock(path)
    async with lock:
        entry = CACHE.create_or_touch(path, got_etag, size, content_type)
        CACHE.store(path, entry, 0, size - 1, resp.content)
    return Response(
        content=resp.content if include_body else b"",
        status_code=200,
        headers={"ETag": got_etag, "Accept-Ranges": "bytes",
                 "Content-Type": content_type,
                 "Content-Length": str(size), "X-Cache": "MISS"})


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/healthz")
async def healthz():
    return {"ok": True, "service": "proxy", "upstream": UPSTREAM_BASE}


@app.get("/__proxy/cache")
async def cache_snapshot():
    return CACHE.snapshot()


@app.post("/__proxy/cache/clear")
async def cache_clear():
    CACHE.clear()
    return {"cleared": True}


@app.get("/__proxy/origin-usage")
async def origin_usage(path: str):
    """Whole-package (200 to a single Range GET) origin usage for one path.

    Returns the entries still waiting for their readers to finish
    (``pending``) and the 20 most recently settled entries, each with
    received/used/unused bytes.
    """
    return await LEDGER.query(path)


@app.api_route("/{path:path}", methods=["GET", "HEAD"])
async def catch_all(path: str, request: Request):
    full_path = "/" + path
    include_body = request.method == "GET"
    range_header = request.headers.get("range")
    if range_header is not None:
        return await handle_ranged_get(full_path, range_header, include_body)
    return await handle_full_get(full_path, include_body)
