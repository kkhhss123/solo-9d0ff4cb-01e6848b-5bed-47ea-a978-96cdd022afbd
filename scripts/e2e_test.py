#!/usr/bin/env python3
"""End-to-end checks for the range-caching proxy against the sample origin.

Pure standard library; both services must already be running:
  origin on $ORIGIN (default http://127.0.0.1:8080)
  proxy  on $PROXY  (default http://127.0.0.1:8000)
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

ORIGIN = os.environ.get("ORIGIN", "http://127.0.0.1:8080")
PROXY = os.environ.get("PROXY", "http://127.0.0.1:8000")
PATH = "/files/sample.bin"

# Must match MAX_VERSION_RETRIES in app/proxy_server.py.
MAX_PROXY_RETRIES = 2

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    mark = "PASS" if cond else "FAIL"
    if cond:
        PASS += 1
    else:
        FAIL += 1
    print(f"[{mark}] {name}" + (f" -- {detail}" if detail and not cond else ""))


def request(base: str, path: str, method: str = "GET",
            headers: dict | None = None) -> tuple[int, dict, bytes]:
    req = urllib.request.Request(base + path, method=method,
                                 headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()


def admin(path: str, payload: dict | None = None, method: str = "POST") -> dict:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(ORIGIN + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())


def origin_requests() -> list[dict]:
    return json.loads(request(ORIGIN, "/__admin/requests", method="GET")[2])["requests"]


def clear_logs() -> None:
    request(ORIGIN, "/__admin/requests", method="DELETE")


def cache_snapshot() -> dict:
    return json.loads(request(PROXY, "/__proxy/cache")[2])


def origin_full(version_etag: str | None = None) -> bytes:
    status, headers, body = request(ORIGIN, PATH)
    assert status == 200
    return body


def main() -> int:
    # ---- reset world ------------------------------------------------------
    request(PROXY, "/__proxy/cache/clear", method="POST")
    admin("/__admin/version", {"version": 1})
    admin("/__admin/delay", {"seconds": 0, "count": 0})
    admin("/__admin/corrupt", {"count": 0})
    admin("/__admin/wrong-etag", {"count": 0})
    clear_logs()

    origin_v1 = origin_full()
    check("origin serves 20000 bytes", len(origin_v1) == 20000)
    _, origin_h, _ = request(ORIGIN, PATH, method="HEAD")
    etag_v1 = origin_h["etag"]
    check("origin advertises strong ETag", etag_v1.startswith('"') and "W/" not in etag_v1,
          etag_v1)

    # ---- 1. suffix and open-ended ranges ---------------------------------
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=-50"})
    check("suffix range -> 206", st == 206 and b == origin_v1[-50:])
    check("suffix content-range", h.get("content-range") == "bytes 19950-19999/20000",
          h.get("content-range"))
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=19990-"})
    check("open-ended range -> 206", st == 206 and b == origin_v1[19990:])

    # ---- 2. partial hit: fetch 0-999, then a wider 0-1999 ----------------
    request(PROXY, "/__proxy/cache/clear", method="POST")
    clear_logs()
    t_start = time.monotonic()
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=0-999"})
    check("first range MISS 206", st == 206 and h.get("x-cache") == "MISS"
          and b == origin_v1[:1000])
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=0-1999"})
    check("overlapping range PARTIAL 206", st == 206 and h.get("x-cache") == "PARTIAL"
          and b == origin_v1[:2000], h.get("x-cache"))
    # Only GETs issued during this section count (the log deque is shared).
    wall_start = time.time() - (time.monotonic() - t_start) - 1
    logs = [r for r in origin_requests() if r["ts"] >= wall_start]
    fill_ranges = [r["range"] for r in logs if r["method"] == "GET" and r["range"]]
    check("only missing sub-interval fetched upstream",
          fill_ranges == ["bytes=0-999", "bytes=1000-1999"], str(fill_ranges))
    check("upstream fill returned 206",
          all(r["status"] == 206 for r in logs if r["method"] == "GET"))
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=500-1500"})
    check("fully covered range HIT", h.get("x-cache") == "HIT"
          and b == origin_v1[500:1501], h.get("x-cache"))
    check("HIT echoes strong ETag", h.get("etag") == etag_v1)
    check("HIT echoes correct Content-Range",
          h.get("content-range") == "bytes 500-1500/20000")
    snap = cache_snapshot()
    segs = snap["files"][PATH][0]["segments"]
    check("segments merged into [0,1999]", segs == [[0, 1999]], str(segs))

    # ---- 3. non-contiguous requests create separate segments --------------
    st, _, b = request(PROXY, PATH, headers={"Range": "bytes=5000-5099"})
    check("distant range fetched", st == 206 and b == origin_v1[5000:5100])
    snap = cache_snapshot()
    segs = snap["files"][PATH][0]["segments"]
    check("two disjoint segments cached", segs == [[0, 1999], [5000, 5099]], str(segs))

    # ---- 4. slow fill must not block a fully cached range ----------------
    admin("/__admin/delay", {"seconds": 2.5, "count": 1})
    clear_logs()
    results: dict[str, tuple] = {}

    def worker(label: str, rng: str) -> None:
        t0 = time.monotonic()
        st, h, b = request(PROXY, PATH, headers={"Range": rng})
        results[label] = (st, h, b, time.monotonic() - t0)

    t_slow = threading.Thread(target=worker, args=("slow", "bytes=9000-9099"))
    t_fast = threading.Thread(target=worker, args=("fast", "bytes=0-99"))
    t_slow.start()
    time.sleep(0.4)  # let the slow fetch get in flight
    t_fast.start()
    t_fast.join(timeout=10)
    t_slow.join(timeout=10)

    fast = results["fast"]
    slow = results["slow"]
    check("cached range returned while another fill is slow",
          fast[0] == 206 and fast[3] < 1.5 and fast[2] == origin_v1[0:100],
          f"elapsed={fast[3]:.2f}s x-cache={fast[1].get('x-cache')}")
    check("slow fill eventually completes 206",
          slow[0] == 206 and slow[3] >= 2.0 and slow[2] == origin_v1[9000:9100],
          f"elapsed={slow[3]:.2f}s")
    check("fast request was a HIT", fast[1].get("x-cache") == "HIT")

    # ---- 5. version switch: proxy re-keys on new strong ETag --------------
    v2 = admin("/__admin/version", {"version": 2})
    etag_v2 = v2["etag"]
    check("new version has different ETag", etag_v2 != etag_v1)
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=0-99"})
    origin_v2 = origin_full()
    check("after switch, bytes come from new version",
          st == 206 and b == origin_v2[:100] and b != origin_v1[:100])
    check("response carries new ETag", h.get("etag") == etag_v2)
    snap = cache_snapshot()
    etags = sorted(e["etag"] for e in snap["files"][PATH])
    check("both versions kept in cache", etag_v1 in etags and etag_v2 in etags,
          str(etags))

    # switch back: old cached version must be served without re-filling bytes
    admin("/__admin/version", {"version": 1})
    clear_logs()
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=0-99"})
    check("rollback serves old cached bytes as HIT",
          st == 206 and h.get("x-cache") == "HIT" and b == origin_v1[:100])
    logs = origin_requests()
    get_ranges = [r["range"] for r in logs if r["method"] == "GET"]
    check("rollback caused zero byte fetches upstream", get_ranges == [], str(get_ranges))

    # ---- 6. version change DURING a slow fill -> retry, retryable error ---
    admin("/__admin/version", {"version": 2})
    # Each fill round contains a metadata HEAD and a range GET; both share the
    # delay budget, so two rounds (original + post-switch retry) need 4.
    admin("/__admin/delay", {"seconds": 2.5, "count": 4})
    clear_logs()
    out: dict = {}

    def version_during_fill() -> None:
        t0 = time.monotonic()
        out["resp"] = request(PROXY, PATH, headers={"Range": "bytes=10000-10099"})
        out["elapsed"] = time.monotonic() - t0

    th = threading.Thread(target=version_during_fill)
    th.start()
    time.sleep(1.0)  # inside the delayed origin GET, still version 2
    admin("/__admin/version", {"version": 3})
    th.join(timeout=20)
    st, h, b = out["resp"]
    origin_v3 = origin_full()
    check("fill racing a version switch retries and returns new version",
          st == 206 and b == origin_v3[10000:10100] and h.get("etag") == admin(
              "/__admin/state", method="GET")["etag"],
          f"status={st} etag={h.get('etag')} elapsed={out['elapsed']:.2f}")
    admin("/__admin/delay", {"seconds": 0, "count": 0})

    # ---- 7. corrupt range reply (length/content-range disagreement) -------
    request(PROXY, "/__proxy/cache/clear", method="POST")
    admin("/__admin/corrupt", {"count": 1})
    clear_logs()
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=7000-7099"})
    check("corrupt 206 is rejected with retryable 502",
          st == 502 and h.get("retry-after") is not None, f"status={st}")
    snap = cache_snapshot()
    cached = snap["files"].get(PATH, [])
    check("corrupt bytes were not cached",
          all(7000 not in [s[0] for s in e["segments"]] for e in cached),
          json.dumps(cached))
    admin("/__admin/corrupt", {"count": 0})
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=7000-7099"})
    check("retry after corruption succeeds with correct bytes",
          st == 206 and b == origin_v3[7000:7100])

    # ---- 7b. persistent version mismatch -> retryable 503 ----------------
    request(PROXY, "/__proxy/cache/clear", method="POST")
    # More wrong-ETag replies than the proxy's retry budget.
    admin("/__admin/wrong-etag", {"count": MAX_PROXY_RETRIES + 2})
    clear_logs()
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=8000-8099"})
    check("persistent ETag mismatch -> retryable 503",
          st == 503 and h.get("retry-after") is not None, f"status={st}")
    detail = json.loads(b.decode())
    check("503 body names wanted/got validators",
          detail.get("wanted", "").startswith('"') and detail.get("got", "").startswith('"'),
          str(detail))
    snap = cache_snapshot()
    check("mismatched bytes were not cached",
          all(not any(s[0] == 8000 for s in e["segments"])
              for e in snap["files"].get(PATH, [])))
    admin("/__admin/wrong-etag", {"count": 0})
    # A later, well-behaved request must still succeed.
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=8000-8099"})
    check("request after mismatch recovery succeeds",
          st == 206 and b == origin_v3[8000:8100])

    # ---- 8. malformed / multi-segment / unsatisfiable ranges --------------
    st, _, _ = request(PROXY, PATH, headers={"Range": "bytes=0-99,200-299"})
    check("multi-segment range -> 400", st == 400)
    st, _, _ = request(PROXY, PATH, headers={"Range": "bytes=abc"})
    check("malformed range -> 400", st == 400)
    st, h, _ = request(PROXY, PATH, headers={"Range": "bytes=999999-"})
    check("unsatisfiable range -> 416", st == 416
          and h.get("content-range") == "bytes */20000")

    # ---- 9. full GET (no Range) caches the whole representation -----------
    request(PROXY, "/__proxy/cache/clear", method="POST")
    st, h, b = request(PROXY, PATH)
    check("full GET -> 200 with whole body", st == 200 and b == origin_v3)
    st, h, b = request(PROXY, PATH, headers={"Range": "bytes=123-456"})
    check("range after full GET is a HIT", h.get("x-cache") == "HIT"
          and b == origin_v3[123:457])
    snap = cache_snapshot()
    entry = next(e for e in snap["files"][PATH] if e["etag"] == h["etag"])
    check("full body stored as one segment", entry["segments"] == [[0, 19999]],
          str(entry["segments"]))

    # ---- 10. HEAD request --------------------------------------------------
    st, h, b = request(PROXY, PATH, method="HEAD",
                       headers={"Range": "bytes=0-99"})
    check("HEAD range -> 206 empty body with headers",
          st == 206 and b == b"" and h.get("content-range")
          == "bytes 0-99/20000" and h.get("content-length") == "100")

    # ---- 11. unknown file --------------------------------------------------
    st, _, _ = request(PROXY, "/files/nope.bin",
                       headers={"Range": "bytes=0-9"})
    check("unknown file -> 404", st == 404)

    # ---- 12. concurrent identical ranges coalesce to one fill -------------
    request(PROXY, "/__proxy/cache/clear", method="POST")
    admin("/__admin/delay", {"seconds": 1.5, "count": 0})
    clear_logs()

    def concurrent_fetch(_i: int):
        return request(PROXY, PATH, headers={"Range": "bytes=3000-3099"})

    with concurrent.futures.ThreadPoolExecutor(5) as pool:
        joined = list(pool.map(concurrent_fetch, range(5)))
    admin("/__admin/delay", {"seconds": 0, "count": 0})
    check("all five concurrent ranges return 206 with correct bytes",
          all(st == 206 and b == origin_v3[3000:3100] for st, _, b in joined))
    logs = origin_requests()
    upstream_gets = [r["range"] for r in logs if r["method"] == "GET"]
    check("identical in-flight ranges coalesce to one upstream fill",
          upstream_gets == ["bytes=3000-3099"], str(upstream_gets))

    print(f"\n{PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
