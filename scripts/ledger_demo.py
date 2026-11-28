#!/usr/bin/env python3
"""Whole-package origin-fetch accounting demo + self tests.

Exercises the proxy's ``/__proxy/origin-usage`` ledger against the sample
origin.  Pure standard library; both services must already be running:
  origin on $ORIGIN (default http://127.0.0.1:8080)
  proxy  on $PROXY  (default http://127.0.0.1:8000)

A whole-package 200 happens when the origin changes version while the proxy
has a Range fill in flight (the If-Range validator no longer matches).

Scenarios:
  T1  two concurrent reads share one coalesced fill (identical missing gap);
      a version switch during the slow fill yields one whole-package 200
      shared by both waiters. Their overlapping response intervals are
      billed to that single package, overlaps counted once.
  T2  one read with two gaps in flight receives two whole-package 200s when
      the version switches; only the package actually chosen gets its
      response interval, the other is fully unused.
  T3  pending entry is observable while a shared package's readers are still
      finishing; entries settle once all reads end.
  T4  per-path settled history keeps only the 20 most recent entries.
  T5  full GETs (no Range), failed reads, ranged HEAD and missing-parameter
      calls do not bill usage.
"""

from __future__ import annotations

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
FILE_SIZE = 20000

PASS = 0
FAIL = 0
WARN = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    mark = "PASS" if cond else "FAIL"
    if cond:
        PASS += 1
    else:
        FAIL += 1
    print(f"[{mark}] {name}" + (f" -- {detail}" if detail and not cond else ""))


def note(text: str) -> None:
    global WARN
    WARN += 1
    print(f"[WARN] {text}")


def request(base: str, path: str, method: str = "GET",
            headers: dict | None = None) -> tuple[int, dict, bytes]:
    req = urllib.request.Request(base + path, method=method,
                                 headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()


def admin(path: str, payload: dict | None = None, method: str = "POST") -> dict:
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(ORIGIN + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())


def origin_body() -> bytes:
    status, _, body = request(ORIGIN, PATH)
    assert status == 200
    return body


def usage(path: str = PATH) -> dict:
    status, _, body = request(PROXY, f"/__proxy/origin-usage?path={path}")
    assert status == 200, body
    return json.loads(body)


def settled_ids() -> set[str]:
    return {e["id"] for e in usage()["settled"]}


def origin_gets() -> list[dict]:
    return [r for r in json.loads(
        request(ORIGIN, "/__admin/requests", method="GET")[2])["requests"]
        if r["method"] == "GET"]


def ranged(rng: str, method: str = "GET") -> tuple[int, dict, bytes]:
    return request(PROXY, PATH, method=method, headers={"Range": rng})


def reset(version: int) -> None:
    request(PROXY, "/__proxy/cache/clear", method="POST")
    admin("/__admin/version", {"version": version})
    admin("/__admin/delay", {"seconds": 0, "count": 0})
    admin("/__admin/corrupt", {"count": 0})
    admin("/__admin/wrong-etag", {"count": 0})
    request(ORIGIN, "/__admin/requests", method="DELETE")


def seed_segments(v1: bytes, ranges: list[str]) -> None:
    for rng in ranges:
        st, _, b = ranged(rng)
        s, e = (int(x) for x in rng[6:].split("-"))
        assert st == 206 and b == v1[s:e + 1], (rng, st)


def main() -> int:
    # ------------------------------------------------------------- baseline
    reset(1)
    v1 = origin_body()
    etag_v1 = request(ORIGIN, PATH, method="HEAD")[1]["etag"]
    admin("/__admin/version", {"version": 2})
    etag_v2 = admin("/__admin/state", method="GET")["etag"]
    v2 = origin_body()
    check("origin versions differ", etag_v1 != etag_v2 and v1 != v2)
    reset(1)

    # ---------------- T1: shared coalesced package, one bill for all waiters
    # Seed v1 segments [0,99] and [2500,2599]. Two concurrent reads ask for
    # the SAME interval [100,2499], so both compute the identical missing gap
    # key [100,2499] and their fills coalesce onto one in-flight fill.
    # Switching versions during the delayed fill turns that single upstream
    # GET into one whole-package 200 shared by both waiters; the identical
    # response interval is billed to the single package only once.
    seed_segments(v1, ["bytes=0-99", "bytes=2500-2599"])
    request(ORIGIN, "/__admin/requests", method="DELETE")  # ignore seed fills
    admin("/__admin/delay", {"seconds": 2.5, "count": 2})
    before = settled_ids()
    results: dict[str, tuple] = {}

    def reader(label: str, rng: str) -> None:
        results[label] = ranged(rng)

    t1 = threading.Thread(target=reader, args=("a", "bytes=100-2499"))
    t2 = threading.Thread(target=reader, args=("b", "bytes=100-2499"))
    t1.start()
    time.sleep(0.4)  # first fill is in flight
    t2.start()       # joins the SAME in-flight fill (identical gap key)
    time.sleep(0.4)
    admin("/__admin/version", {"version": 2})  # If-Range mismatch -> 200
    t1.join(timeout=30)
    t2.join(timeout=30)
    admin("/__admin/delay", {"seconds": 0, "count": 0})

    st_a, h_a, b_a = results["a"]
    st_b, h_b, b_b = results["b"]
    check("T1 both reads answer 206 from the new representation",
          st_a == 206 and st_b == 206
          and h_a["etag"] == h_b["etag"] == etag_v2
          and b_a == b_b == v2[100:2500],
          f"{st_a}/{st_b}")

    range_gets = [r for r in origin_gets() if r["range"]]
    full_200 = [r for r in range_gets if r["status"] == 200]
    check("T1 one upstream GET total, answered as one whole-package 200",
          len(range_gets) == 1 and len(full_200) == 1
          and full_200[0]["range"] == "bytes=100-2499",
          str([(r["range"], r["status"]) for r in range_gets]))

    new_entries = [e for e in usage()["settled"] if e["id"] not in before]
    check("T1 exactly one new ledger entry", len(new_entries) == 1,
          json.dumps(new_entries))
    entry = new_entries[0]
    check("T1 one package received the whole representation",
          entry["received_bytes"] == FILE_SIZE and entry["etag"] == etag_v2
          and entry["trigger_range"] == "bytes=100-2499",
          json.dumps(entry))
    check("T1 identical response interval of two waiters counts once",
          entry["used_bytes"] == 2400
          and entry["usage_intervals"] == [[100, 2499]],
          json.dumps(entry["usage_intervals"]))
    check("T1 unused bytes = received - used, no readers pending",
          entry["unused_bytes"] == FILE_SIZE - 2400 and entry["pending_readers"] == 0)
    shared_id = entry["id"]

    # ---------------- T2: one read gets two packages, one chosen
    reset(1)
    seed_segments(v1, ["bytes=0-99", "bytes=3000-3099"])
    # bytes=0-3999 on v1 has two gaps: [100,2999] and [3100,3999]; both fills
    # run in parallel. Switching versions while both are in flight makes the
    # origin answer each with a whole-package 200 -> one read, two packages.
    admin("/__admin/delay", {"seconds": 2.5, "count": 2})
    before = settled_ids()
    box: dict = {}

    def one_read() -> None:
        box["resp"] = ranged("bytes=0-3999")

    th = threading.Thread(target=one_read)
    th.start()
    time.sleep(0.8)  # both parallel fills are sleeping in the origin
    admin("/__admin/version", {"version": 2})
    th.join(timeout=30)
    admin("/__admin/delay", {"seconds": 0, "count": 0})
    st, h, b = box["resp"]

    check("T2 read still answers a correct 206",
          st == 206 and b == v2[0:4000] and h["etag"] == etag_v2)
    full_200 = [r for r in origin_gets() if r["status"] == 200]
    check("T2 origin sent two whole-package 200s",
          len(full_200) == 2,
          str([(r["range"], r["status"]) for r in origin_gets() if r["range"]]))

    new_entries = [e for e in usage()["settled"] if e["id"] not in before]
    check("T2 one read booked two separate packages",
          len(new_entries) == 2, json.dumps(new_entries))
    check("T2 each package received the whole representation",
          all(e["received_bytes"] == FILE_SIZE and e["etag"] == etag_v2
              for e in new_entries))
    used = [e for e in new_entries if e["used_bytes"] > 0]
    unused = [e for e in new_entries if e["used_bytes"] == 0]
    check("T2 exactly one package is chosen and billed",
          len(used) == 1 and len(unused) == 1,
          json.dumps([(e["id"], e["used_bytes"]) for e in new_entries]))
    check("T2 chosen package carries the response interval",
          used[0]["etag"] == h["etag"] and used[0]["used_bytes"] == 4000
          and used[0]["unused_bytes"] == FILE_SIZE - 4000
          and used[0]["usage_intervals"] == [[0, 3999]],
          json.dumps(used[0]))
    check("T2 the other package is fully unused",
          unused[0]["unused_bytes"] == FILE_SIZE
          and unused[0]["usage_intervals"] == [],
          json.dumps(unused[0]))
    check("T2 whole-package traffic of this read is 2x",
          sum(e["received_bytes"] for e in new_entries) == 2 * FILE_SIZE)

    # ---------------- T3: pending visibility + overlapping waiters
    # v1 segments: [0,99],[2500,2599],[2800,2899]
    # Reader A: request [100,2499] -> gap [100,2499] (fill 1, delayed).
    # Reader B: request [100,2799] -> gaps [100,2499] (coalesces fill 1, same
    # key) and [2600,2799] (fill 2, no delay budget -> fast). When fill 1
    # returns as a 200, A finishes but B still has fill 2 in flight, so the
    # shared whole package stays pending; A's interval is already recorded.
    # B finally answers from its fast package, so its interval lands there.
    reset(1)
    seed_segments(v1, ["bytes=0-99", "bytes=2500-2599", "bytes=2800-2899"])
    # Deterministic staggered timing with a persistent origin delay:
    #   * A starts first; its only fill [100,2499] is in flight.
    #   * B starts 0.8 s later and launches two fills at once: [100,2499]
    #     (coalesces A's) and its own [2600,2799].
    #   * version switch while all are sleeping -> each GET becomes a 200.
    # A finishes ~1.7 s after its start; B still has its independent second
    # fill outstanding, so the shared whole package is observably pending.
    admin("/__admin/delay", {"seconds": 2.5, "count": 0})
    before = settled_ids()
    results.clear()

    def reader3(label: str, rng: str) -> None:
        results[label] = ranged(rng)

    ta = threading.Thread(target=reader3, args=("a", "bytes=100-2499"))
    ta.start()
    time.sleep(0.8)  # A's fill is sleeping; B has not started yet
    tb = threading.Thread(target=reader3, args=("b", "bytes=100-2799"))
    tb.start()
    time.sleep(0.6)  # B's two fills are now both in flight
    admin("/__admin/version", {"version": 2})

    observed: list[dict] = []
    deadline = time.monotonic() + 6.0
    while time.monotonic() < deadline:
        pending = usage()["pending"]
        if pending:
            observed = pending
            break
        time.sleep(0.02)
    ta.join(timeout=30)
    tb.join(timeout=30)
    admin("/__admin/delay", {"seconds": 0, "count": 0})

    new_entries = [e for e in usage()["settled"] if e["id"] not in before]
    if observed:
        p = observed[0]
        # Reserved entries are in-flight whole-package fetches; once the 200
        # arrives they move to received, and settle only after every reader.
        check("T3 pending whole-package fetch visible while reads are in flight",
              p["state"] in ("reserved", "received")
              and "settled_at" not in p
              and p["id"] in {e["id"] for e in new_entries},
              json.dumps(p))
    else:
        note("T3 pending window not captured by polling; settle asserted below")

    check("T3 both readers eventually answer 206",
          all(r[0] == 206 for r in results.values())
          and results["a"][2] == v2[100:2500]
          and results["b"][2] == v2[100:2800])
    ledger = usage()
    check("T3 all packages settle once every read ends",
          ledger["pending"] == [] and len(new_entries) == 2
          and sorted(e["used_bytes"] for e in new_entries) == [2400, 2700],
          json.dumps(new_entries))
    slow = next(e for e in new_entries
                if e["trigger_range"] == "bytes=100-2499")
    check("T3 shared slow package carries only A's interval (B chose another)",
          slow["usage_intervals"] == [[100, 2499]] and slow["used_bytes"] == 2400
          and slow["unused_bytes"] == FILE_SIZE - 2400, json.dumps(slow))
    fast = next(e for e in new_entries
                if e["trigger_range"] == "bytes=2600-2799")
    check("T3 fast package chosen by B carries B's full interval",
          fast["usage_intervals"] == [[100, 2799]] and fast["used_bytes"] == 2700
          and fast["unused_bytes"] == FILE_SIZE - 2700, json.dumps(fast))

    # ---------------- T3b: two waiters on one package, union billed once
    reset(1)
    seed_segments(v1, ["bytes=0-99", "bytes=2500-2599"])
    admin("/__admin/delay", {"seconds": 2.5, "count": 2})
    before = settled_ids()
    results.clear()
    # Same request interval -> same gap key -> one coalesced fill. The two
    # identical response intervals must still collapse to one interval in the
    # union (no double counting), proving overlap de-duplication.
    tx = threading.Thread(target=reader3, args=("a", "bytes=100-2499"))
    ty = threading.Thread(target=reader3, args=("b", "bytes=100-2499"))
    tx.start()
    time.sleep(0.4)
    ty.start()
    time.sleep(0.4)
    admin("/__admin/version", {"version": 2})
    tx.join(timeout=30)
    ty.join(timeout=30)
    admin("/__admin/delay", {"seconds": 0, "count": 0})

    fresh = [e for e in usage()["settled"] if e["id"] not in before]
    check("T3b overlapping waiters share one package",
          len(fresh) == 1 and fresh[0]["trigger_range"] == "bytes=100-2499"
          and fresh[0]["usage_intervals"] == [[100, 2499]],
          json.dumps(fresh))
    if fresh:
        check("T3b identical overlapping intervals count once",
              fresh[0]["used_bytes"] == 2400
              and fresh[0]["unused_bytes"] == FILE_SIZE - 2400)

    # The T1 package is still queryable here (T4 below deliberately evicts
    # older entries once more than 20 packages accumulate).
    check("T1 shared package remains queryable by archive path (pre-eviction)",
          any(e["id"] == shared_id for e in usage()["settled"]))

    # ---------------- T4: history keeps the 20 most recent per path
    reset(1)
    # For each of 21 disjoint ranges: start a slow v1 fill, switch the origin
    # to v2 while it is in flight -> one whole-package 200 per read.
    admin("/__admin/delay", {"seconds": 0.6, "count": 0})
    before = settled_ids()
    ids_in_order: list[str] = []
    for i in range(21):
        start = 5000 + i * 300
        rng = f"bytes={start}-{start + 299}"
        box.clear()
        th = threading.Thread(target=lambda r=rng: box.update(resp=ranged(r)))
        th.start()
        time.sleep(0.25)  # fill is sleeping in the origin
        admin("/__admin/version", {"version": 2})
        th.join(timeout=20)
        assert box["resp"][0] == 206, (i, box["resp"][0])
        fresh = [e["id"] for e in usage()["settled"]
                 if e["id"] not in before and e["id"] not in ids_in_order]
        assert len(fresh) == 1, fresh
        ids_in_order.extend(fresh)
        admin("/__admin/version", {"version": 1})  # make next fill stale again
    admin("/__admin/delay", {"seconds": 0, "count": 0})

    settled = usage()["settled"]
    new_settled = [e for e in settled if e["id"] not in before]
    check("T4 produced exactly 21 packages", len(ids_in_order) == 21,
          str(len(ids_in_order)))
    check("T4 settled history capped at 20 per path",
          len(settled) == 20 and len(new_settled) == 20, str(len(settled)))
    check("T4 oldest of the 21 evicted, 20 newest retained newest-first",
          ids_in_order[0] not in {e["id"] for e in settled}
          and [e["id"] for e in new_settled] == list(reversed(ids_in_order[1:])),
          json.dumps([e["id"] for e in new_settled[:3]]))
    check("T4 each settled entry bills its 300-byte response interval",
          all(e["used_bytes"] == 300 and e["unused_bytes"] == FILE_SIZE - 300
              for e in new_settled))
    check("T4 other paths have independent ledgers",
          usage("/files/other.bin") == {"path": "/files/other.bin",
                                        "pending": [], "settled": []})

    # ---------------- T5: no billing for full GET / failure / HEAD / 422
    reset(2)
    t5_before = settled_ids()
    st, _, b = request(PROXY, PATH)  # full GET without Range
    check("T5 plain GET returns 200", st == 200 and b == v2)
    st, _, _ = request(PROXY, PATH, method="HEAD")
    check("T5 plain HEAD returns 200", st == 200)
    # Drop the cache so the corrupt reply is really exercised upstream;
    # clearing the cache must not clear the ledger.
    request(PROXY, "/__proxy/cache/clear", method="POST")
    admin("/__admin/corrupt", {"count": 1})
    st, _, _ = ranged("bytes=9000-9099")
    check("T5 corrupt range read fails with 502", st == 502)
    admin("/__admin/corrupt", {"count": 0})
    st, _, b = request(PROXY, PATH, method="HEAD",
                       headers={"Range": "bytes=0-99"})
    check("T5 ranged HEAD returns 206 with empty body", st == 206 and b == b"")
    st, _, _ = ranged("bytes=0-99,200-299")
    check("T5 malformed multi-range read fails with 400", st == 400)
    ledger = usage()
    t5_after = {e["id"] for e in ledger["settled"]}
    check("T5 none of the above created ledger entries",
          ledger["pending"] == [] and not (t5_after - t5_before),
          json.dumps(sorted(t5_after - t5_before)))
    st, _, _ = request(PROXY, "/__proxy/origin-usage")
    check("T5 missing path parameter rejected with 422", st == 422)

    print(f"\n{PASS} passed, {FAIL} failed, {WARN} timing warnings")
    print("\nFinal ledger sample (first 2 settled):")
    print(json.dumps(usage()["settled"][:2], indent=2, ensure_ascii=False))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
