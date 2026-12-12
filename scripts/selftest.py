#!/usr/bin/env python3
"""End-to-end contract self-test for the streaming edit service.

Can run standalone (spawns run.py on a random port with a temp workspace) or
against a running server:  BASE_URL=http://127.0.0.1:8080 python3 scripts/selftest.py
"""
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent.parent
BASE = os.environ.get("BASE_URL", "").rstrip("/")
PORT = int(os.environ.get("SELFTEST_PORT", "18080"))

PASS = 0
FAIL = 0
FAILURES = []


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS", name)
    else:
        FAIL += 1
        FAILURES.append((name, detail))
        print("  FAIL", name, "::", detail)


def request(method, path, body=None, raw=None, ctype=None, timeout=60):
    url = BASE + path
    data = None
    headers = {}
    if raw is not None:
        data = raw if isinstance(raw, bytes) else raw.encode("utf-8")
        headers["Content-Type"] = ctype or "application/octet-stream"
    elif body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            txt = resp.read()
            return resp.status, txt
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def j(method, path, **kw):
    st, txt = request(method, path, **kw)
    try:
        return st, json.loads(txt.decode("utf-8"))
    except Exception:
        return st, {"_raw": txt.decode("utf-8", "replace")}


def wait_health(timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            st, _ = request("GET", "/healthz", timeout=5)
            if st == 200:
                return True
        except Exception:
            pass
        time.sleep(0.3)
    return False


def put_file(path, content, raw_bytes=None, ctype="text/plain; charset=utf-8"):
    if raw_bytes is not None:
        return request("PUT", "/api/files/" + path, raw=raw_bytes, ctype=ctype)
    return request("PUT", "/api/files/" + path, raw=content, ctype=ctype)


def get_raw(path):
    st, txt = request("GET", "/api/files/" + path + "?raw=1")
    return st, txt


def open_stream():
    st, body = j("POST", "/api/streams", body={})
    assert st == 201, (st, body)
    return body["id"]


def push(sid, data):
    if isinstance(data, str):
        data = data.encode("utf-8")
    return j("POST", "/api/streams/%s/push" % sid, raw=data)


def finish(sid, action="merge"):
    if action == "cancel":
        return j("POST", "/api/streams/%s/cancel" % sid, body={})
    return j("POST", "/api/streams/%s/finish" % sid, body={"action": "merge"})


def ed(p, o, n):
    return ("<ed><p>%s</p><o>%s</o><n>%s</n></ed>" % (p, o, n)).encode("utf-8")


def wait_until(fn, timeout=6.0, interval=0.05):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if fn():
                return True
        except Exception:
            pass
        time.sleep(interval)
    return False


def raw_conn():
    u = urlsplit(BASE)
    return socket.create_connection((u.hostname, u.port or 80), timeout=20)


def read_http_response(sock):
    """Read one HTTP/1.x response: returns (status, headers, body)."""
    f = sock.makefile("rb")
    line = f.readline().decode("latin1").strip()
    parts = line.split(" ", 2)
    status = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 0
    headers = {}
    while True:
        hline = f.readline()
        if hline in (b"\r\n", b"\n", b""):
            break
        k, _, v = hline.decode("latin1").partition(":")
        headers[k.strip().lower()] = v.strip()
    body = b""
    if "content-length" in headers:
        n = int(headers["content-length"])
        while len(body) < n:
            chunk = f.read(n - len(body))
            if not chunk:
                break
            body += chunk
    else:
        body = f.read()
    return status, headers, body


def raw_push_head(sid, extra):
    return ("POST /api/streams/%s/push HTTP/1.1\r\nHost: t\r\n"
            "Content-Type: application/octet-stream\r\n%s\r\n" % (sid, extra))


def main():
    global BASE
    proc = None
    ws = None
    if not BASE:
        ws = tempfile.mkdtemp(prefix="gsb-selftest-ws-")
        env = dict(os.environ, WORKSPACE_ROOT=ws, PORTS=str(PORT), ACCESS_LOG="0",
                   PYTHONUNBUFFERED="1")
        logf = open(os.path.join(ws, "server.log"), "wb")
        proc = subprocess.Popen([sys.executable, "-u", str(ROOT / "run.py")],
                                cwd=str(ROOT), env=env, stdout=logf, stderr=subprocess.STDOUT)
        BASE = "http://127.0.0.1:%d" % PORT
        if not wait_health():
            print("server failed to start; log:")
            print(open(os.path.join(ws, "server.log"), "rb").read().decode("utf-8", "replace"))
            return 2

    try:
        test_health_and_index()
        test_file_crud_limits()
        test_worked_example()
        test_chunk_equivalence()
        test_oversize_bad_item()
        test_unclosed_and_bad_utf8()
        test_conflict_409()
        test_validation_reasons()
        test_aliases_and_concurrency()
        test_push_busy_during_inflight()
        test_truncated_push_rollback()
        test_oversize_timing_and_resume()
        test_metrics()
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()

    print("\n================ SELFTEST ================")
    print("PASS=%d FAIL=%d" % (PASS, FAIL))
    for n, d in FAILURES:
        print("  FAILED:", n, "->", d)
    return 1 if FAIL else 0


def test_health_and_index():
    print("\n[1] health / api index")
    st, body = j("GET", "/healthz")
    check("health 200", st == 200 and body.get("ok") is True, (st, body))
    st, body = j("GET", "/api")
    check("api index lists endpoints", st == 200 and "endpoints" in body, st)
    st, _ = request("GET", "/")
    check("ui index served", st == 200)
    st, txt = request("GET", "/app.js")
    check("app.js served", st == 200 and b"Streaming" not in txt and b"addEventListener" in txt, st)
    st, txt = request("GET", "/styles.css")
    check("styles.css served", st == 200 and b"--primary" in txt, st)
    st, body = j("OPTIONS", "/api/streams")
    check("CORS preflight", st == 204, st)


def test_file_crud_limits():
    print("\n[2] file CRUD / limits / safety")
    st, _ = put_file("a", "x<y")
    check("put a=x<y", st == 200, st)
    st, _ = put_file("b", "1")
    check("put b=1", st == 200, st)
    st, body = j("GET", "/api/files/a")
    check("json get a content", st == 200 and body.get("content") == "x<y", body)
    st, txt = get_raw("a")
    check("raw get a bytes", st == 200 and txt == b"x<y", (st, txt))
    st, body = j("GET", "/api/files")
    paths = {f["path"] for f in body.get("files", [])}
    check("list contains a,b", {"a", "b"} <= paths, paths)

    big = b"x" * (256 * 1024)
    st, body = request("PUT", "/api/files/big", raw=big)
    check("exactly 256KiB accepted", st == 200, (st, body[:200]))
    st, body = request("PUT", "/api/files/too-big", raw=b"x" * (256 * 1024 + 1))
    check("256KiB+1 rejected 413", st == 413, (st, body[:200]))
    st, body = request("PUT", "/api/files/badutf", raw=b"\xff\xfe\x00")
    check("invalid utf8 rejected 400", st == 400, (st, body[:200]))
    st, body = request("PUT", "/api/files/%2e%2e%2fescape", raw=b"x")
    check("traversal rejected", st in (400, 403), (st, body[:200]))
    st, body = request("GET", "/api/files/does-not-exist")
    check("missing file 404", st == 404, st)
    st, body = j("POST", "/api/files", body={"path": "created.json", "content": '{"k":1}'})
    check("POST /api/files create", st == 201 and body.get("path") == "created.json", (st, body))
    st, body = j("DELETE", "/api/files/created.json")
    check("delete file", st == 200 and body.get("deleted") == "created.json", (st, body))
    st, _ = request("GET", "/api/files/created.json?raw=1")
    check("deleted gone 404", st == 404, st)
    # nested path
    st, _ = put_file("src/nested/deep.txt", "nested")
    check("nested path write", st == 200, st)
    st, txt = get_raw("src/nested/deep.txt")
    check("nested path read", st == 200 and txt == b"nested", (st, txt))


def test_worked_example():
    print("\n[3] the exact spec worked example")
    put_file("a", "x<y")
    put_file("b", "1")
    sid = open_stream()
    # 开流后用文件能力把 b 改成 2（与流无关的文件改动）
    st, _ = put_file("b", "2")
    check("b changed to 2 via file API while stream open", st == 200, st)
    payload = b"<<ed><p>a</p><o>&lt;</o><n>-</n></ed>"
    st, body = push(sid, payload)
    check("push 200", st == 200, (st, body))
    check("explain_bytes == 1", body.get("explain_bytes") == 1,
          "got %r" % body.get("explain_bytes"))
    check("one block / one ok", body.get("blocks") == 1 and body.get("items_ok") == 1
          and body.get("items_rejected") == 0, body)
    check("touched is [a]", body.get("touched_files") == ["a"], body.get("touched_files"))
    item = (body.get("recent_items") or [{}])[-1]
    check("item a status ok", item.get("path") == "a" and item.get("status") == "ok", item)

    st, body = finish(sid, "merge")
    check("merge 200", st == 200, (st, body))
    check("merge status merged", body.get("status") == "merged", body.get("status"))
    check("merge explain_bytes == 1", body.get("explain_bytes") == 1, body.get("explain_bytes"))
    check("merge merged_files [a]", body.get("merged_files") == ["a"], body.get("merged_files"))
    mitems = body.get("items") or []
    check("merge items has a ok", any(i.get("path") == "a" and i.get("status") == "ok" for i in mitems),
          mitems)
    st, a = get_raw("a")
    check("file a == x-y", st == 200 and a == b"x-y", (st, a))
    st, b = get_raw("b")
    check("file b == 2 (unrelated direct edit preserved)", st == 200 and b == b"2", (st, b))
    st, body = j("GET", "/api/streams/%s" % sid)
    check("terminal stream released snapshot", st == 200 and body.get("released") is True
          and body.get("status") == "merged", body)


def test_chunk_equivalence():
    print("\n[4] arbitrary byte splitting equivalence over HTTP")
    # two identical files with unique markers (each old string occurs once)
    seed = "前缀安全区 pre <beta> post GAMMA_TOKEN tail 结尾"
    put_file("eq1", seed)
    put_file("eq2", seed)
    payload = (
        "前缀说明文字 << 散落 < 字节 "
        + ed("eq1", "&lt;beta&gt;", "[B]").decode()
        + " 中间说明 "
        + ed("eq1", "GAMMA_TOKEN", "GAMMA!").decode()
        + " 尾部 x-y"
    ).encode("utf-8")
    # same payload targeting eq2
    payload2 = payload.replace(b"eq1", b"eq2")

    s1 = open_stream()
    st, b1 = push(s1, payload)
    check("one-shot push ok", st == 200 and b1.get("items_ok") == 2, (st, b1))
    check("one-shot both edits ok", b1.get("items_ok") == 2 and b1.get("items_rejected") == 0, b1)
    st, m1 = finish(s1)
    check("one-shot merge ok", st == 200 and m1.get("status") == "merged", (st, m1))

    s2 = open_stream()
    # byte-by-byte for the first 40 bytes (may split multibyte sequences),
    # then 3-byte slices for the rest -- every byte delivered exactly once.
    first = 40
    for i in range(0, min(first, len(payload2))):
        st, bb = push(s2, payload2[i:i + 1])
        if st != 200:
            check("byte push %d" % i, False, (st, bb)); break
    for i in range(first, len(payload2), 3):
        st, bb = push(s2, payload2[i:i + 3])
        if st != 200:
            check("slice push %d" % i, False, (st, bb)); break
    st, stt = j("GET", "/api/streams/%s" % s2)
    check("split stream counters equal one-shot",
          stt.get("explain_bytes") == m1.get("explain_bytes")
          and stt.get("blocks") == m1.get("blocks")
          and stt.get("items_ok") == m1.get("items_ok")
          and stt.get("items_rejected") == m1.get("items_rejected"),
          {"split": {k: stt.get(k) for k in ("explain_bytes", "blocks", "items_ok", "items_rejected")},
           "one": {k: m1.get(k) for k in ("explain_bytes", "blocks", "items_ok", "items_rejected")}})
    st, m2 = finish(s2)
    check("split merge ok", st == 200 and m2.get("status") == "merged", (st, m2))
    st, c1 = get_raw("eq1")
    st, c2 = get_raw("eq2")
    check("split result bytes identical to one-shot", c1 == c2, (len(c1), len(c2)))
    expected = "前缀安全区 pre [B] post GAMMA! tail 结尾".encode("utf-8")
    check("entity + plain replacement exact result", c1 == expected, c1[:120])


def test_oversize_bad_item():
    print("\n[5] >64KiB body skip-to-close records exactly one bad item")
    put_file("ov-target", "MARKER-OLD-value")
    prefix = b"<p>ov-target</p><o>MARKER-OLD</o><n>MARKER-NEW</n>"
    # Build an oversized block whose body is >64KiB (padding inside o-ish text)
    big_body = b"<p>ov-bad</p><o>" + b"z" * 70000 + b"</o><n>x</n>"
    payload = b"BEFORE<ed>" + big_body + b"</ed>AFTER" + ed("ov-target", "MARKER-OLD", "MARKER-NEW")
    sid = open_stream()
    st, body = push(sid, payload)
    check("oversize push accepted", st == 200, (st, body))
    check("exactly one bad item", body.get("bad_items") == 1 and body.get("blocks") == 2,
          {k: body.get(k) for k in ("bad_items", "blocks", "items_rejected", "items_ok")})
    reasons = [i.get("reason") for i in body.get("recent_items", [])]
    check("bad reason body_too_large present", "body_too_large" in reasons, reasons)
    st, m = finish(sid)
    check("merge succeeds alongside bad item", st == 200 and m.get("status") == "merged", (st, m))
    st, txt = get_raw("ov-target")
    check("valid sibling edit applied", txt == b"MARKER-NEW-value", txt)
    # the oversized block referenced nonexistent ov-bad anyway; ensure no crash/state leak
    st, items = j("GET", "/api/streams/%s/items?limit=10" % sid)
    check("item log readable", st == 200 and items.get("count", 0) >= 2, items)


def test_unclosed_and_bad_utf8():
    print("\n[6] unclosed / bad UTF-8 void the stream at finish")
    put_file("unc", "keep-me")
    sid = open_stream()
    push(sid, b"<ed><p>unc</p><o>keep</o><n>changed</n>")  # no </ed>
    st, body = finish(sid)
    check("unclosed -> 422", st == 422 and body.get("reason") == "unclosed_ed", (st, body))
    st, txt = get_raw("unc")
    check("workspace untouched after void", txt == b"keep-me", txt)

    put_file("badu", "keep")
    sid2 = open_stream()
    push(sid2, b"outer-\xff-bytes")
    push(sid2, ed("badu", "keep", "gone"))
    st, body = finish(sid2)
    check("bad utf8 -> 422 bad_utf8", st == 422 and body.get("reason") == "bad_utf8", (st, body))
    st, txt = get_raw("badu")
    check("bad-utf8 stream did not merge", txt == b"keep", txt)


def test_conflict_409():
    print("\n[7] merge conflict detection (only touched files)")
    put_file("cf", "version-1")
    sid = open_stream()
    st, body = push(sid, ed("cf", "version-1", "version-stream"))
    check("stream edit applied to sandbox", body.get("items_ok") == 1, body)
    # external modification after snapshot
    st, _ = put_file("cf", "version-external")
    check("external write ok", st == 200, st)
    st, body = finish(sid)
    check("conflict -> 409", st == 409 and body.get("error") == "conflict", (st, body))
    paths = [c.get("path") for c in body.get("conflicts", [])]
    check("conflicts name cf", paths == ["cf"], paths)
    st, txt = get_raw("cf")
    check("conflicting file preserved original (external state)", txt == b"version-external", txt)
    st, sb = j("GET", "/api/streams/%s" % sid)
    check("conflict stream terminal + released", sb.get("status") == "conflict" and sb.get("released") is True, sb)

    # clean merge after snapshot, and unrelated file change does not conflict
    put_file("ok1", "one")
    put_file("ok2", "two")
    sid2 = open_stream()
    put_file("ok2", "two-updated-directly")  # unrelated to stream
    push(sid2, ed("ok1", "one", "one-merged"))
    st, body = finish(sid2)
    check("unrelated changed file does not 409", st == 200 and body.get("status") == "merged", (st, body))
    st, t1 = get_raw("ok1"); st, t2 = get_raw("ok2")
    check("touched file merged", t1 == b"one-merged", t1)
    check("unrelated direct edit preserved", t2 == b"two-updated-directly", t2)


def test_validation_reasons():
    print("\n[8] per-item validation reasons")
    put_file("vv", "aaa")
    put_file("grow", b"START" + b"x" * (256 * 1024 - 5))
    sid = open_stream()
    blocks = b"".join([
        ed("missing-file", "x", "y"),                 # not_found
        b"<ed><p>vv</p><o></o><n>z</n></ed>",        # empty_old
        ed("vv", "bbb", "z"),                         # old_not_found
        ed("vv", "aa", "q"),                          # old_not_unique (aaa has 2 starts)
        ed("grow", "START", "Y" * 10),                # result_too_large
        ed("vv", "aaa", "bbb"),                       # ok
    ])
    st, body = push(sid, blocks)
    check("all blocks processed", st == 200 and body.get("blocks") == 6, body)
    check("1 ok + 5 rejected", body.get("items_ok") == 1 and body.get("items_rejected") == 5, body)
    st, m = finish(sid)
    check("merge with mixed items 200", st == 200 and m.get("status") == "merged", (st, m))
    st, txt = get_raw("vv")
    check("only ok edit applied -> bbb", txt == b"bbb", txt)
    st, g = get_raw("grow")
    check("too-large result rejected, file stays 256KiB", len(g) == 256 * 1024 and g.startswith(b"STARTx"), len(g))
    st, items = j("GET", "/api/streams/%s/items?limit=50" % sid)
    reasons = {i["seq"]: i.get("reason") for i in items.get("items", [])}
    check("reason not_found", reasons.get(1) == "not_found", reasons)
    check("reason empty_old", reasons.get(2) == "empty_old", reasons)
    check("reason old_not_found", reasons.get(3) == "old_not_found", reasons)
    check("reason old_not_unique", reasons.get(4) == "old_not_unique", reasons)
    check("reason result_too_large", reasons.get(5) == "result_too_large", reasons)
    check("seq6 ok", items["items"][5]["status"] == "ok", items["items"][5])


def test_aliases_and_concurrency():
    print("\n[9] API aliases + 16-way concurrency")
    put_file("alias-f", "alias-old")  # must exist before the snapshot open
    st, body = j("POST", "/api/stream", body={})  # singular alias
    check("POST /api/stream alias opens", st == 201 and body.get("id"), (st, body))
    sid = body["id"]
    st, body = j("POST", "/api/streams/%s/chunks" % sid, raw=ed("alias-f", "alias-old", "alias-new"))
    check("/chunks push alias", st == 200 and body.get("items_ok") == 1, (st, body))
    st, body = j("GET", "/api/streams/%s/status" % sid)
    check("/status alias", st == 200 and body.get("id") == sid, st)
    st, body = j("POST", "/api/streams/%s/merge" % sid, body={})
    check("/merge shortcut", st == 200 and body.get("status") == "merged", (st, body))
    st, txt = get_raw("alias-f")
    check("alias flow file correct", txt == b"alias-new", txt)

    # 16 concurrent streams, each its own file
    for i in range(16):
        put_file("cc%02d" % i, "old-%d" % i)
    import threading
    errors = []

    def worker(i):
        try:
            s = open_stream()
            st, b = push(s, ed("cc%02d" % i, "old-%d" % i, "new-%d" % i))
            if st != 200 or b.get("items_ok") != 1:
                errors.append((i, "push", st, b))
                return
            st, m = finish(s)
            if st != 200 or m.get("status") != "merged":
                errors.append((i, "merge", st, m))
        except Exception as exc:  # noqa: BLE001
            errors.append((i, "exc", repr(exc)))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
    for t in threads: t.start()
    for t in threads: t.join(timeout=120)
    check("16 concurrent streams all merge", not errors, errors[:3])
    ok_all = True
    for i in range(16):
        st, txt = get_raw("cc%02d" % i)
        if txt != ("new-%d" % i).encode():
            ok_all = False
            check("cc%02d content" % i, False, txt)
    check("all 16 concurrent files correct", ok_all)

    # cancel path
    sid = open_stream()
    st, body = j("POST", "/api/streams/%s/cancel" % sid, body={})
    check("cancel 200", st == 200 and body.get("status") == "cancelled", (st, body))
    st, body = j("POST", "/api/streams/%s/push" % sid, raw=b"x")
    check("push after terminal rejected 409", st == 409, (st, body))
    st, body = j("GET", "/api/streams/nope")
    check("unknown stream 404", st == 404, st)
    st, body = j("GET", "/api/streams")
    check("stream list endpoint", st == 200 and "streams" in body, st)


def test_push_busy_during_inflight():
    print("\n[11] merge during an in-flight chunked push -> busy; merge after -> z")
    put_file("a", "x")
    sid = open_stream()

    # Agent streams two directives in ONE chunked push: a: x->y, then y->z.
    sock = raw_conn()
    sock.sendall(raw_push_head(sid, "Transfer-Encoding: chunked\r\n"
                                   "Connection: close\r\n").encode())
    ed1 = b"<ed><p>a</p><o>x</o><n>y</n></ed>"
    sock.sendall(("%x\r\n" % len(ed1)).encode() + ed1 + b"\r\n")

    # 查在途: the in-flight push and its first closed directive are visible.
    ok = wait_until(lambda: j("GET", "/api/streams/%s" % sid)[1].get("push_active"))
    check("in-flight push visible via query (push_active)", ok)
    st, s1 = j("GET", "/api/streams/%s" % sid)
    check("first directive rehearsed during push",
          s1.get("items_ok") == 1 and s1.get("touched_files") == ["a"], s1)
    st, it = j("GET", "/api/streams/%s/items?tail=1&limit=5" % sid)
    check("items log timely shows the closed directive (刷新明细)",
          st == 200 and any(i.get("path") == "a" and i.get("status") == "ok"
                            for i in it.get("items", [])), it)

    # 首条刚到就点「合入」-> 立即报忙，不写文件也不关流。
    st, body = finish(sid)
    check("merge during push -> 409 stream_busy",
          st == 409 and body.get("error") == "stream_busy" and body.get("busy") is True,
          (st, body))
    check("busy merge left stream open", body.get("status") == "open", body.get("status"))
    st, a = get_raw("a")
    check("busy merge wrote nothing (a still x)", st == 200 and a == b"x", (st, a))
    st, s2 = j("GET", "/api/streams/%s" % sid)
    check("stream still open/pushing after busy",
          s2.get("status") == "open" and s2.get("push_active") is True, s2)
    # cancel is equally refused while pushing
    st, body = j("POST", "/api/streams/%s/cancel" % sid, body={})
    check("cancel during push -> 409 busy, stream open",
          st == 409 and body.get("error") == "stream_busy"
          and body.get("status") == "open", (st, body))

    # 传完: second directive + terminal chunk.
    ed2 = b"<ed><p>a</p><o>y</o><n>z</n></ed>"
    sock.sendall(("%x\r\n" % len(ed2)).encode() + ed2 + b"\r\n" + b"0\r\n\r\n")
    st, _h, resp = read_http_response(sock)
    sock.close()
    check("chunked push completes 200", st == 200, (st, resp[:200]))
    try:
        pj = json.loads(resp.decode("utf-8"))
    except Exception:
        pj = {}
    check("push applied both directives", pj.get("items_ok") == 2
          and pj.get("blocks") == 2 and pj.get("push_active") is False, pj)

    # 传完再合入 -> a 应变成 z。
    st, m = finish(sid)
    check("merge after completed push", st == 200 and m.get("status") == "merged", (st, m))
    st, a = get_raw("a")
    check("a == z after merge", st == 200 and a == b"z", (st, a))


def test_truncated_push_rollback():
    print("\n[12] truncated body -> push fails, counters/items/sandbox/scope restored")
    # ---- Content-Length not satisfied
    put_file("t1", "hello")
    sid = open_stream()
    payload = b"<ed><p>t1</p><o>hello</o><n>CHANGED</n></ed>"
    sock = raw_conn()
    sock.sendall(raw_push_head(sid, "Content-Length: %d\r\nConnection: close\r\n"
                                    % (len(payload) + 500)).encode() + payload)
    sock.shutdown(socket.SHUT_WR)  # EOF long before Content-Length is met
    st, _h, resp = read_http_response(sock)
    sock.close()
    try:
        err = json.loads(resp.decode("utf-8"))
    except Exception:
        err = {}
    check("short Content-Length -> 400 truncated_body",
          st == 400 and err.get("error") == "truncated_body", (st, resp[:200]))
    ok = wait_until(lambda: (lambda s: s.get("bytes_received") == 0
                             and not s.get("push_active"))(
                        j("GET", "/api/streams/%s" % sid)[1]))
    check("rollback visible on the stream", ok)
    st, s = j("GET", "/api/streams/%s" % sid)
    check("counters restored to pre-push",
          s.get("bytes_received") == 0 and s.get("blocks") == 0
          and s.get("items_ok") == 0 and s.get("items_rejected") == 0
          and s.get("explain_bytes") == 0, s)
    check("conflict-check scope restored (touched empty)",
          s.get("touched_files") == [], s.get("touched_files"))
    check("stream still open after truncated push", s.get("status") == "open", s.get("status"))
    st, items = j("GET", "/api/streams/%s/items" % sid)
    check("item log rolled back", items.get("count") == 0 and items.get("items") == [], items)
    # sandbox rolled back: the pre-truncation edit left no trace
    st, body = push(sid, ed("t1", "hello", "world"))
    check("push after rollback sees original bytes",
          st == 200 and body.get("items_ok") == 1, body)
    st, m = finish(sid)
    check("merge after rollback", st == 200 and m.get("status") == "merged", (st, m))
    st, t = get_raw("t1")
    check("t1 == world (truncated edit left no trace)", st == 200 and t == b"world", (st, t))

    # ---- chunked body without terminal chunk
    put_file("t2", "keep")
    sid = open_stream()
    payload = b"<ed><p>t2</p><o>keep</o><n>LOST</n></ed>"
    sock = raw_conn()
    sock.sendall(raw_push_head(sid, "Transfer-Encoding: chunked\r\n"
                                    "Connection: close\r\n").encode())
    sock.sendall(("%x\r\n" % len(payload)).encode() + payload + b"\r\n")
    sock.shutdown(socket.SHUT_WR)  # missing the terminal 0-chunk
    st, _h, resp = read_http_response(sock)
    sock.close()
    check("chunked without terminal chunk -> 400", st == 400, (st, resp[:200]))
    ok = wait_until(lambda: (lambda s: s.get("bytes_received") == 0
                             and not s.get("push_active"))(
                        j("GET", "/api/streams/%s" % sid)[1]))
    check("chunked rollback visible", ok)
    st, s = j("GET", "/api/streams/%s" % sid)
    check("chunked truncation fully rolled back",
          s.get("bytes_received") == 0 and s.get("blocks") == 0
          and s.get("touched_files") == [] and s.get("status") == "open", s)
    st, t = get_raw("t2")
    check("workspace untouched by truncated push", st == 200 and t == b"keep", (st, t))
    st, body = push(sid, ed("t2", "keep", "kept"))
    st, m = finish(sid)
    check("stream usable after chunked rollback",
          st == 200 and m.get("status") == "merged", (st, m))
    st, t = get_raw("t2")
    check("t2 == kept", st == 200 and t == b"kept", (st, t))


def test_oversize_timing_and_resume():
    print("\n[13] >64KiB bad item waits for </ed>; mid-char/mid-tag resume")
    put_file("ov2", "keep-me")
    sid = open_stream()
    st, body = push(sid, b"<ed><p>ov2</p><o>" + b"z" * 70000)  # crosses 64KiB, no close yet
    check("oversize prefix accepted", st == 200, (st, body))
    check("no bad item before </ed> arrives",
          body.get("bad_items") == 0 and body.get("blocks") == 0, body)
    st, body = push(sid, b"</o><n>x</n></ed>")
    check("exactly one bad item once </ed> arrives",
          body.get("bad_items") == 1 and body.get("blocks") == 1, body)
    reasons = [i.get("reason") for i in body.get("recent_items", [])]
    check("bad reason body_too_large", "body_too_large" in reasons, reasons)
    st, body = push(sid, ed("ov2", "keep-me", "still-ok"))
    check("following block parsed normally", st == 200 and body.get("items_ok") == 1, body)
    st, m = finish(sid)
    check("merge ok after split oversize block", st == 200 and m.get("status") == "merged", (st, m))
    st, t = get_raw("ov2")
    check("sibling edit applied", st == 200 and t == b"still-ok", (st, t))

    # unclosed oversize body at finish -> 422 unclosed_ed, zero bad items
    sid = open_stream()
    push(sid, b"<ed>" + b"y" * 70000)
    st, body = finish(sid)
    check("unclosed oversize -> 422 unclosed_ed",
          st == 422 and body.get("reason") == "unclosed_ed", (st, body))
    check("no bad item recorded for unclosed oversize",
          body.get("bad_items") == 0 and body.get("blocks") == 0, body)

    # ---- resume after splits inside a multibyte char / inside a tag, with a
    # truncated (rolled-back) push in between: result == one-shot of the
    # successfully pushed bytes.
    payload = "说明文字<".encode("utf-8") + ed("t3", "ALPHA", "贝塔") + "尾".encode("utf-8")
    put_file("t3", "前缀ALPHA后缀")
    sid0 = open_stream()
    st, b0 = push(sid0, payload)
    check("one-shot reference push", st == 200 and b0.get("items_ok") == 1, (st, b0))
    st, m0 = finish(sid0)
    check("one-shot reference merge", st == 200 and m0.get("status") == "merged", (st, m0))
    ref_explain = m0.get("explain_bytes")

    cuts = {
        "mid-char": payload.index("贝".encode("utf-8")) + 1,   # inside 贝 (3-byte char)
        "mid-tag": payload.index(b"<ed>") + 2,                 # inside the <ed> tag
    }
    for name, cut in cuts.items():
        put_file("t3", "前缀ALPHA后缀")
        sid = open_stream()
        st, b1 = push(sid, payload[:cut])
        check("%s: first fragment pushed" % name, st == 200, (st, b1))
        # a truncated push in the middle is discarded entirely
        frag = payload[cut:cut + 8]
        sock = raw_conn()
        sock.sendall(raw_push_head(sid, "Content-Length: %d\r\nConnection: close\r\n"
                                        % (len(frag) + 100)).encode() + frag)
        sock.shutdown(socket.SHUT_WR)
        st, _h, _r = read_http_response(sock)
        sock.close()
        check("%s: middle truncated push -> 400" % name, st == 400, st)
        wait_until(lambda: not j("GET", "/api/streams/%s" % sid)[1].get("push_active"))
        st, mid = j("GET", "/api/streams/%s" % sid)
        check("%s: counters resumed at end of first fragment" % name,
              mid.get("bytes_received") == len(payload[:cut]), mid.get("bytes_received"))
        st, b2 = push(sid, payload[cut:])
        check("%s: continuation pushed" % name, st == 200, (st, b2))
        check("%s: counters equal one-shot" % name,
              b2.get("explain_bytes") == ref_explain and b2.get("blocks") == 1
              and b2.get("items_ok") == 1 and b2.get("items_rejected") == 0, b2)
        st, m = finish(sid)
        check("%s: merge ok" % name, st == 200 and m.get("status") == "merged", (st, m))
        st, t = get_raw("t3")
        check("%s: file identical to one-shot" % name,
              st == 200 and t == "前缀贝塔后缀".encode("utf-8"), (st, t))


def test_metrics():
    print("\n[10] metrics endpoint")
    st, m = j("GET", "/api/metrics")
    check("metrics ok with rss", st == 200 and isinstance(m.get("rss_bytes"), int) and m["rss_bytes"] > 0, m)
    print("     RSS=%.1f MiB HWM=%.1f MiB threads=%s" % (
        m["rss_bytes"] / 1048576, (m.get("rss_max_bytes") or 0) / 1048576, m.get("threads")))


if __name__ == "__main__":
    sys.exit(main())
