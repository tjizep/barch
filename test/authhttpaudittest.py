#!/usr/bin/env python3
"""
Auth, ACL, HTTP, sessions, and perm_index audit tests - TODO 1252-1260.
"""
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import time

import scale
import redis

scale.workdir()
PORT = scale.port(default=14992)
HTTP_PORT = scale.port(1, default=14993)
BINARY = os.environ.get("BARCHD", os.path.join(os.getcwd(), "barchd"))
if not os.path.exists(BINARY):
    print("SKIP: no barchd at %s" % BINARY)
    sys.exit(scale.SKIPPED)

DATA = os.path.join(os.getcwd(), "authhttpaudit_data")
shutil.rmtree(DATA, ignore_errors=True)
os.makedirs(DATA, exist_ok=True)

LOG = open(os.path.join(os.getcwd(), "authhttpaudittest.log"), "w")
proc = subprocess.Popen(
    [BINARY, "--port", str(PORT), "--bind", "127.0.0.1", "--dir", DATA,
     "--no-save-on-exit",
     "-c", "save_interval=86400000"],
    stdout=LOG, stderr=LOG,
)

end = time.time() + 60
while time.time() < end:
    if proc.poll() is not None:
        LOG.close()
        raise RuntimeError("barchd exited early with %s:\n%s"
                           % (proc.returncode, open(LOG.name).read()))
    try:
        socket.create_connection(("127.0.0.1", PORT), timeout=0.5).close()
        break
    except OSError:
        time.sleep(0.1)
else:
    proc.kill()
    raise RuntimeError("barchd did not listen on %d" % PORT)

failures = 0


def check(ok, what):
    global failures
    print("  %-72s %s" % (what, "pass" if ok else "FAIL"), flush=True)
    if not ok:
        failures += 1


def conn(space=None):
    c = redis.Redis(host="127.0.0.1", port=PORT, socket_timeout=20,
                    decode_responses=True, single_connection_client=True)
    if space:
        c.execute_command("USE", space)
    return c


def http_req(method, path, body=None, headers=None):
    hdrs = dict(headers or {})
    c = http.client.HTTPConnection("127.0.0.1", HTTP_PORT, timeout=15)
    try:
        c.request(method, path, body=body, headers=hdrs)
        r = c.getresponse()
        raw = r.read()
        sid = None
        for k, v in r.getheaders():
            if k.lower() == "set-cookie" and v.startswith("sid="):
                sid = v.split(";")[0]
        return r.status, raw, sid
    finally:
        c.close()


try:
    adm = conn()

    print("1. ACL DEL clears space overrides & rejects ':' usernames (TODO 1253)", flush=True)
    for cmd in (
        ("ACL", "SETUSER", "bad:name", "on", ">pw", "+read"),
        ("KSPACE", "ACL", "priv", "SETUSER", "bad:name", "on", "+read"),
    ):
        try:
            adm.execute_command(*cmd)
            check(False, "rejected %r" % (cmd[:4],))
        except redis.ResponseError:
            check(True, "rejected %r" % (cmd[:4],))

    adm.execute_command("priv:SET", "secret", "top")
    adm.execute_command("ACL", "SETUSER", "tempu", "on", ">pw1", "+read")
    adm.execute_command("KSPACE", "ACL", "priv", "SETUSER", "tempu", "on", "+write", "+keys")
    adm.execute_command("ACL", "DEL", "tempu")
    # Re-create tempu with read-only global rights; old priv +write must NOT survive
    adm.execute_command("ACL", "SETUSER", "tempu", "on", ">pw2", "+read")
    u = conn()
    u.execute_command("AUTH", "tempu", "pw2")
    try:
        u.execute_command("priv:SET", "secret", "pwned")
        check(False, "re-created user cannot write via deleted user's space override")
    except redis.ResponseError as e:
        check("not authorized" in str(e), "re-created user refused write (%s)" % e)
    u.close()
    adm.execute_command("ACL", "DEL", "tempu")

    print("2. HTTP START port validation (TODO 1258)", flush=True)
    site = conn("auditweb")
    site.execute_command("SETF", "WHO", '''
function call() return "who" end
function who(req, res)
    res.body = simdjson.encode({user = barch.user()})
    res.code = 200
end
function service()
    return {kind = "resource", route = "/who", methods = {GET = who}, send = "application/json"}
end
''')
    site.execute_command("SETF", "LOGIN", '''
function call() return "login" end
function login(req, res)
    local j = simdjson.parse(req.body)
    if barch.auth(j.user, j.pass) then
        res.body = simdjson.encode({ok = true, user = barch.user()})
        res.code = 200
    else
        res.body = simdjson.encode({ok = false})
        res.code = 401
    end
end
function service()
    return {kind = "resource", route = "/login", methods = {POST = login},
            accept = "application/json", send = "application/json"}
end
''')
    site.execute_command("SETF", "HDR", '''
function call() return "hdr" end
function hdr(req, res, params, query)
    local mode = (query and query.mode) or ""
    if mode == "hval" then
        res:header("X-Test", "ok\\r\\nEvil: 1")
    elseif mode == "hname" then
        res:header("X-Bad:Name", "ok")
    elseif mode == "cookie" then
        res:cookie("c", "v\\r\\nInjected: 1")
    elseif mode == "redir" then
        res:redirect("/ok\\r\\nInjected: 1")
    else
        res:header("X-Ok", "clean")
        res.body = "ok"
        res.code = 200
    end
end
function service()
    return {kind = "resource", route = "/hdr", methods = {GET = hdr}, send = "text/plain"}
end
''')
    site.execute_command("SETF", "FILES", '''
function call() return "files" end
function service()
    return {kind = "files", route = "/files/*", root = "/pub"}
end
''')
    site.execute_command("SETF", "CONF", '''
function call() return "conf" end
function service()
    return {kind = "http", bind = "127.0.0.1", user = "web", keys = {"WHO", "LOGIN", "HDR", "FILES"}}
end
''')
    site.execute_command("FS", "PUT", "/pub/data.txt", "0123456789abcdef", "TYPE", "text/plain")

    for bad_port in ("0", "70000", "99999999999999999999999"):
        try:
            site.execute_command("HTTP", "START", "CONF", bad_port, "127.0.0.1")
            check(False, "HTTP START rejects invalid port %s" % bad_port)
        except redis.ResponseError as e:
            check("port" in str(e).lower(), "HTTP START rejects port %s (%s)" % (bad_port, e))

    started = site.execute_command("HTTP", "START", "CONF", str(HTTP_PORT), "127.0.0.1")
    check(any("port=%d" % HTTP_PORT in line for line in started), "HTTP server started on %d" % HTTP_PORT)

    print("3. handle_file() enforces per-space ACL on server's own space (TODO 1254)", flush=True)
    st, raw, _ = http_req("GET", "/files/data.txt")
    check(st == 200 and raw == b"0123456789abcdef", "files served before space deny (%d)" % st)
    adm.execute_command("KSPACE", "ACL", "auditweb", "SETUSER", "web", "on", "-read")
    st, _, _ = http_req("GET", "/files/data.txt")
    check(st == 403, "files route returns 403 when web loses read on own space (%d)" % st)
    adm.execute_command("KSPACE", "ACL", "auditweb", "DEL", "web")
    st, raw, _ = http_req("GET", "/files/data.txt")
    check(st == 200 and raw == b"0123456789abcdef", "files served again after override removed (%d)" % st)

    print("4. Range header strict parsing & multipart fallback (TODO 1258)", flush=True)
    st, raw, _ = http_req("GET", "/files/data.txt", headers={"Range": "bytes=2-5"})
    check(st == 206 and raw == b"2345", "valid single range returns 206 (%d, %r)" % (st, raw))
    st, _, _ = http_req("GET", "/files/data.txt", headers={"Range": "bytes=999-"})
    check(st == 416, "unsatisfiable valid range returns 416 (%d)" % st)
    for bad_range in ("bytes=--5", "bytes=0-5abc", "bytes=-1-5", "bytes=0-1, 2-3", "bytes=5-2"):
        st, raw, _ = http_req("GET", "/files/data.txt", headers={"Range": bad_range})
        check(st == 200 and raw == b"0123456789abcdef",
              "malformed/multipart range %r falls back to 200 (%d)" % (bad_range, st))

    print("5. barch.auth() session fixation, rotation, empty user, web password (TODO 1252, 1255)", flush=True)
    adm.execute_command("ACL", "SETUSER", "alice", "on", ">alicepw", "+read")
    # Attacker pre-sets a chosen sid cookie before login
    st, raw, new_sid = http_req(
        "POST", "/login",
        body=json.dumps({"user": "alice", "pass": "alicepw"}),
        headers={"Content-Type": "application/json", "Cookie": "sid=attacker_chosen_fixed_sid"},
    )
    check(st == 200 and new_sid and new_sid != "sid=attacker_chosen_fixed_sid",
          "login rotates away from pre-supplied sid (%d, %r)" % (st, new_sid))
    st_att, raw_att, _ = http_req("GET", "/who", headers={"Cookie": "sid=attacker_chosen_fixed_sid"})
    check(st_att == 200 and json.loads(raw_att)["user"] == "web",
          "attacker's fixed sid stayed anonymous (%r)" % raw_att)
    st_ok, raw_ok, _ = http_req("GET", "/who", headers={"Cookie": new_sid})
    check(st_ok == 200 and json.loads(raw_ok)["user"] == "alice",
          "rotated sid authenticates as alice (%r)" % raw_ok)

    # Empty username logs in as default and persists across requests
    st_def, raw_def, def_sid = http_req(
        "POST", "/login",
        body=json.dumps({"user": "", "pass": "empty"}),
        headers={"Content-Type": "application/json", "Cookie": new_sid},
    )
    check(st_def == 200 and json.loads(raw_def)["user"] == "default" and def_sid and def_sid != new_sid,
          "empty user logs in as default and rotates sid (%r, %r)" % (raw_def, def_sid))
    st_old, raw_old, _ = http_req("GET", "/who", headers={"Cookie": new_sid})
    check(st_old == 200 and json.loads(raw_old)["user"] == "web",
          "previous sid invalidated on re-login (%r)" % raw_old)
    st_def2, raw_def2, _ = http_req("GET", "/who", headers={"Cookie": def_sid})
    check(st_def2 == 200 and json.loads(raw_def2)["user"] == "default",
          "default session persists across requests (%r)" % raw_def2)

    # Setting a password on web blocks empty-password barch.auth("web", "")
    adm.execute_command("ACL", "SETUSER", "web", "on", ">webpw", "+read")
    st_w1, _, _ = http_req(
        "POST", "/login",
        body=json.dumps({"user": "web", "pass": ""}),
        headers={"Content-Type": "application/json"},
    )
    check(st_w1 == 401, "web with password refuses empty secret in barch.auth (%d)" % st_w1)
    st_w2, _, _ = http_req(
        "POST", "/login",
        body=json.dumps({"user": "web", "pass": "webpw"}),
        headers={"Content-Type": "application/json"},
    )
    check(st_w2 == 200, "web with password accepts right secret in barch.auth (%d)" % st_w2)
    adm.execute_command("ACL", "DEL", "web")
    adm.execute_command("ACL", "DEL", "alice")

    print("6. CRLF injection rejected in res:header / res:cookie / res:redirect (TODO 1259)", flush=True)
    st_c, raw_c, _ = http_req("GET", "/hdr")
    check(st_c == 200 and raw_c == b"ok", "clean header succeeds (%d, %r)" % (st_c, raw_c))
    for mode, want in (
        ("hval", b"CR, LF, or NUL"),
        ("hname", b"invalid HTTP header name"),
        ("cookie", b"CR, LF, or NUL"),
        ("redir", b"CR, LF, or NUL"),
    ):
        st_b, raw_b, _ = http_req("GET", "/hdr?mode=" + mode)
        check(st_b == 500 and want in raw_b,
              "CRLF/invalid header rejected for %s (%d, %r)" % (mode, st_b, raw_b[:80]))

    site.execute_command("HTTP", "STOP")
    site.close()

    print("7. perm_index rejects out-of-range chain indices in config JSON (TODO 1260)", flush=True)
    cfg = conn("configuration")
    cfg.set("idxaudit.index.bad", '{"source":"composite","fields":2,"pinned":0,"ready":[99],"building":[]}')
    idx = conn("idxaudit")
    listed = idx.execute_command("INDEX", "LIST")
    check(listed == [], "corrupt index definition with out-of-range chain is ignored (%r)" % (listed,))
    try:
        idx.execute_command("INDEX", "FIND", "bad", "0", "a")
        check(False, "INDEX FIND refuses corrupt definition")
    except redis.ResponseError as e:
        check("can't be read" in str(e), "INDEX FIND refuses corrupt definition (%s)" % e)
    idx.close()
    cfg.close()
    adm.close()

finally:
    proc.terminate()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        proc.kill()
    LOG.close()

if failures:
    print("auth/http audit test FAILED: %d" % failures, flush=True)
    sys.exit(1)
print("auth/http audit test ok", flush=True)
