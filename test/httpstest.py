# HTTPS from a kind = "http" declaration, and what HTTP START and HTTP STATUS
# say about it. STATUS said ssl=off for a listener with a cert and no proto,
# while START said TLS for the same listener - TODO 1050. Skipped when there
# is no openssl to make a certificate with.
import http.client
import os
import shutil
import ssl
import subprocess
import sys

import redis

import barch
import scale

PORT = scale.port(default=16300)
HTTPS_PORT = scale.port(1, default=16300)

scale.workdir()

PAGE = r'''
function call()
    return "page"
end

function getpage(req, res)
    res.body = "secure page"
    res.code = 200
end

function transport()
    return {
        kind = "resource",
        route = "/page",
        methods = {GET = getpage},
        send = "text/plain",
    }
end
'''

# %(ssl)s is the ssl table, or nothing for a plain listener
CONF = r'''
function call()
    return "httpsconf"
end

function transport()
    return {
        kind = "http",
        port = %(port)d,
        bind = "127.0.0.1",
        keys = {"PAGE"},
        %(ssl)s
    }
end
'''


def make_tls_files():
    """a self-signed certificate and its key; None with no openssl"""
    if not shutil.which("openssl"):
        return None
    cert, key = os.path.abspath("https.crt"), os.path.abspath("https.key")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", key, "-out", cert],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return cert, key


def ssl_line(lines):
    """the ssl= line of a START or STATUS reply"""
    for line in lines:
        s = line.decode() if isinstance(line, bytes) else line
        if s.startswith("ssl="):
            return s
    return None


def https_get(cert, path):
    ctx = ssl.create_default_context(cafile=cert)
    conn = http.client.HTTPSConnection("127.0.0.1", HTTPS_PORT, context=ctx, timeout=5)
    try:
        conn.request("GET", path, headers={"Connection": "close"})
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


tls = make_tls_files()
if tls is None:
    print("SKIP https test: no openssl to make a certificate with")
    sys.exit(scale.SKIPPED)
cert, key = tls

print("start https test", flush=True)
barch.start("0.0.0.0", PORT)
barch.ping("127.0.0.1", PORT)
r = redis.Redis(host="127.0.0.1", port=PORT, db=0, protocol=2)
failures = 0


def check(cond, what):
    global failures
    if not cond:
        failures += 1
        print("FAIL:", what, flush=True)


def run(label, ssl_table, want, serves_https):
    """start with ssl_table, check START and STATUS both say want, then stop"""
    r.execute_command("SETF", "httpsconf", CONF % {"port": HTTPS_PORT, "ssl": ssl_table})
    started = r.execute_command("HTTP", "START", "HTTPSCONF")
    try:
        check(ssl_line(started) == want, "%s: START says %r" % (label, ssl_line(started)))
        status = r.execute_command("HTTP", "STATUS")
        check(ssl_line(status) == want, "%s: STATUS says %r" % (label, ssl_line(status)))
        if serves_https:
            code, body = https_get(cert, "/page")
            check((code, body) == (200, b"secure page"),
                  "%s: HTTPS GET gave %r %r" % (label, code, body))
    finally:
        r.execute_command("HTTP", "STOP")


try:
    r.execute_command("FLUSHDB")
    assert r.execute_command("SETF", "page", PAGE) == b"OK"

    run("plain", "", "ssl=off", False)
    # the case TODO 1050 is about: TLS runs, and no proto names it
    # long strings, so a Windows path keeps its backslashes - TODO 1052
    run("cert files", 'ssl = { cert = [[%s]], key = [[%s]] },' % (cert, key), "ssl=TLS", True)
    run("cert files and proto",
        'ssl = { cert = [[%s]], key = [[%s]], proto = "TLSv1.3" },' % (cert, key),
        "ssl=TLSv1.3", True)
    # inline PEM takes the other loading path; STATUS must agree there too
    pem_cert, pem_key = open(cert).read(), open(key).read()
    run("inline PEM", 'ssl = { cert = [[%s]], key = [[%s]] },' % (pem_cert, pem_key),
        "ssl=TLS", True)
finally:
    try:
        r.execute_command("HTTP", "STOP")
    except Exception:
        pass
    barch.stop()

if failures:
    print("https test: %d failure(s)" % failures)
    sys.exit(1)
print("complete https test")
