"""Local sample origin for the range-caching proxy.

Features
--------
* Serves deterministic generated sample files with versioned *strong* ETags
  (``"v<n>-<hash>"`` -- quoted, no ``W/`` prefix).
* Honours single-segment ``Range`` requests (suffix, open-ended and clamped).
* Admin controls (all under ``/__admin``) to switch the served version, add a
  delay to range responses, inject a wrong-content-ranges response and inspect
  the exact ``Range`` headers this origin received.

Run directly with uvicorn; see docker-compose.yml.
"""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections import deque
from dataclasses import dataclass, field
from threading import Lock

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

app = FastAPI(title="Sample origin", version="1.0")

# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------

@dataclass
class OriginState:
    version: int = 1
    # Delay applied to requests that carry a Range header (seconds).
    range_delay: float = 0.0
    # Only delay the next N range requests; <= 0 means "every range request".
    delay_remaining: int = 0
    # When > 0, answer that many range requests with a 206 whose body length
    # disagrees with the advertised Content-Range (proxy validation test).
    corrupt_remaining: int = 0
    # When > 0, answer that many 206 range replies with a strong ETag that
    # does not match the representation the proxy selected (version mismatch).
    wrong_etag_remaining: int = 0
    request_log: deque = field(default_factory=lambda: deque(maxlen=200))
    lock: Lock = field(default_factory=Lock)


STATE = OriginState()


# ---------------------------------------------------------------------------
# Deterministic sample files
# ---------------------------------------------------------------------------

FILE_SIZE = 20000
FILE_CONTENT_TYPE = "application/octet-stream"


def build_file(version: int) -> bytes:
    """Deterministic 20 KB blob whose bytes change with *version*."""
    seed = f"archive-v{version}".encode()
    prefix = seed + b"|".ljust(64 - len(seed), b"-")
    out = bytearray(prefix)
    counter = 0
    while len(out) < FILE_SIZE:
        block = hashlib.sha256(seed + counter.to_bytes(4, "little")).digest()
        out.extend(block)
        counter += 1
    return bytes(out[:FILE_SIZE])


_FILE_CACHE: dict[int, bytes] = {}


def get_file(version: int) -> bytes:
    if version not in _FILE_CACHE:
        _FILE_CACHE[version] = build_file(version)
    return _FILE_CACHE[version]


def strong_etag(version: int) -> str:
    digest = hashlib.sha256(get_file(version)).hexdigest()[:16]
    return f'"v{version}-{digest}"'


# ---------------------------------------------------------------------------
# Range parsing (single segment only)
# ---------------------------------------------------------------------------

def parse_range(header: str, size: int) -> tuple[int, int] | None:
    """Parse a single-segment Range header into inclusive [start, end]."""
    if not header.startswith("bytes="):
        return None
    spec = header[len("bytes="):].strip()
    if "," in spec or not spec:
        return None
    start_s, sep, end_s = spec.partition("-")
    if sep != "-":
        return None
    try:
        if start_s == "":  # suffix range: bytes=-N
            suffix = int(end_s)
            if suffix <= 0:
                return None
            start = max(0, size - suffix)
            end = size - 1
        else:
            start = int(start_s)
            end = int(end_s) if end_s else size - 1
    except ValueError:
        return None
    if start < 0 or end < 0 or start > end:
        return None
    if start >= size:
        return None
    return start, min(end, size - 1)


# ---------------------------------------------------------------------------
# Logging / admin models
# ---------------------------------------------------------------------------

class VersionIn(BaseModel):
    version: int = Field(gt=0, le=10_000)


class DelayIn(BaseModel):
    seconds: float = Field(ge=0, le=120)
    count: int = Field(default=0, ge=0, description="0 = every range request")


class CountIn(BaseModel):
    count: int = Field(ge=0, le=100)


def log_request(request: Request, status: int, note: str = "") -> None:
    entry = {
        "ts": round(time.time(), 3),
        "method": request.method,
        "path": request.url.path,
        "range": request.headers.get("range"),
        "if_range": request.headers.get("if-range"),
        "if_none_match": request.headers.get("if-none-match"),
        "status": status,
        "version": STATE.version,
    }
    if note:
        entry["note"] = note
    with STATE.lock:
        STATE.request_log.append(entry)


# ---------------------------------------------------------------------------
# File routes
# ---------------------------------------------------------------------------

@app.get("/files/{name}")
@app.head("/files/{name}")
async def get_file_range(name: str, request: Request):
    if name != "sample.bin":
        log_request(request, 404)
        return JSONResponse({"detail": "unknown file"}, status_code=404)

    with STATE.lock:
        delay = STATE.range_delay
        range_header = request.headers.get("range")

        if range_header and delay > 0:
            # A finite budget counts down; delay_remaining == 0 means "every
            # range request" while range_delay is positive.
            if STATE.delay_remaining > 0:
                STATE.delay_remaining -= 1
            do_delay = True
        else:
            do_delay = False

        if range_header and STATE.corrupt_remaining > 0:
            STATE.corrupt_remaining -= 1
            do_corrupt = True
        else:
            do_corrupt = False

        if range_header and STATE.wrong_etag_remaining > 0:
            STATE.wrong_etag_remaining -= 1
            do_wrong_etag = True
        else:
            do_wrong_etag = False

    if do_delay:
        # Non-blocking so admin calls and other requests are still served.
        await asyncio.sleep(delay)

    # Re-read the version AFTER the wait: an admin version switch during a
    # delayed reply must take effect for the response we are about to build.
    with STATE.lock:
        version = STATE.version
    data = get_file(version)
    etag = strong_etag(version)
    common_headers = {
        "ETag": etag,
        "Accept-Ranges": "bytes",
        "Cache-Control": "no-cache",
    }

    # Conditional GET (proxy metadata validation).
    inm = request.headers.get("if-none-match")
    if inm is not None:
        requested = [t.strip() for t in inm.split(",")]
        if "*" in requested or etag in requested:
            log_request(request, 304)
            return Response(status_code=304, headers=common_headers)

    if range_header is None:
        log_request(request, 200)
        return Response(
            content=data if request.method == "GET" else b"",
            headers={**common_headers, "Content-Type": FILE_CONTENT_TYPE,
                     "Content-Length": str(len(data))},
            status_code=200,
        )

    parsed = parse_range(range_header, len(data))
    if parsed is None:
        log_request(request, 416)
        return Response(
            status_code=416,
            headers={**common_headers,
                     "Content-Range": f"bytes */{len(data)}"},
        )

    start, end = parsed

    # If-Range: a mismatched validator means the client should get the whole
    # new representation instead of a partial from a stale one.
    if_range = request.headers.get("if-range")
    if if_range is not None and if_range.strip() != etag:
        log_request(request, 200, note="if-range mismatch -> full body")
        return Response(
            content=data if request.method == "GET" else b"",
            headers={**common_headers, "Content-Type": FILE_CONTENT_TYPE,
                     "Content-Length": str(len(data)), "ETag": etag},
            status_code=200,
        )

    body = data[start:end + 1]
    if do_corrupt:
        # Advertise the full range in headers but return a truncated body:
        # Content-Length/body then disagree with Content-Range, which a
        # validating proxy must refuse to cache.
        body = body[:max(1, len(body) // 2)]

    reply_headers = {
        **common_headers,
        "Content-Type": FILE_CONTENT_TYPE,
        "Content-Length": str(len(body)),
        "Content-Range": f"bytes {start}-{end}/{len(data)}",
    }
    note = ""
    if do_corrupt:
        note = "corrupt"
    if do_wrong_etag:
        # A 206 carrying a different strong ETag: simulates an origin whose
        # representation changed but which still answers with a partial.
        other = 999 if STATE.version != 999 else 998
        reply_headers["ETag"] = strong_etag(other)
        note = (note + " " if note else "") + "wrong-etag"

    log_request(request, 206, note=note.strip())
    return Response(
        content=body if request.method == "GET" else b"",
        status_code=206,
        headers=reply_headers,
    )


# ---------------------------------------------------------------------------
# Admin routes
# ---------------------------------------------------------------------------

@app.post("/__admin/version")
async def set_version(payload: VersionIn, request: Request):
    with STATE.lock:
        STATE.version = payload.version
    log_request(request, 200, note=f"version set to {payload.version}")
    return {"version": payload.version, "etag": strong_etag(payload.version)}


@app.post("/__admin/delay")
async def set_delay(payload: DelayIn, request: Request):
    with STATE.lock:
        STATE.range_delay = payload.seconds
        STATE.delay_remaining = payload.count
    log_request(request, 200, note=f"delay={payload.seconds}s count={payload.count}")
    return {"range_delay": payload.seconds, "delay_remaining": payload.count}


@app.post("/__admin/corrupt")
async def set_corrupt(payload: CountIn, request: Request):
    with STATE.lock:
        STATE.corrupt_remaining = payload.count
    log_request(request, 200, note=f"corrupt_remaining={payload.count}")
    return {"corrupt_remaining": payload.count}


@app.post("/__admin/wrong-etag")
async def set_wrong_etag(payload: CountIn, request: Request):
    with STATE.lock:
        STATE.wrong_etag_remaining = payload.count
    log_request(request, 200, note=f"wrong_etag_remaining={payload.count}")
    return {"wrong_etag_remaining": payload.count}


@app.get("/__admin/requests")
async def get_requests(request: Request):
    with STATE.lock:
        return {"requests": list(STATE.request_log)}


@app.delete("/__admin/requests")
async def clear_requests(request: Request):
    with STATE.lock:
        STATE.request_log.clear()
    return {"cleared": True}


@app.get("/__admin/state")
async def get_state(request: Request):
    with STATE.lock:
        version = {
            "version": STATE.version,
            "etag": strong_etag(STATE.version),
            "range_delay": STATE.range_delay,
            "delay_remaining": STATE.delay_remaining,
            "corrupt_remaining": STATE.corrupt_remaining,
            "wrong_etag_remaining": STATE.wrong_etag_remaining,
            "file_size": FILE_SIZE,
            "logged_requests": len(STATE.request_log),
        }
    return version


@app.get("/healthz")
async def healthz():
    return {"ok": True, "service": "origin"}
