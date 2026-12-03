#!/usr/bin/env python3
"""Which RPC methods does this xrpld accept? Found from the binary and a running node, not from source.

usage: probe_methods.py XRPLD_BINARY NODE_URL(non-admin port)
Candidates are every lowercase identifier in the binary; each is sent with no parameters.
unknownCmd -> not a method; noPermission / 403 -> administrator-only; anything else -> a client method.
"""
import concurrent.futures, json, random, re, sys, urllib.error, urllib.request

binary, url = sys.argv[1], sys.argv[2]
data = open(binary, "rb").read()
cands = sorted({m.group(0).decode() for m in re.finditer(rb"(?<![A-Za-z0-9_])[a-z][a-z0-9]*(?:_[a-z0-9]+)*(?![A-Za-z0-9_])", data)
                if 3 <= len(m.group(0)) <= 40})
print(f"{len(cands)} candidate names in {binary}", file=sys.stderr)


def probe(name):
    ip = "10.%d.%d.%d" % (random.randrange(1, 255), random.randrange(256), random.randrange(1, 255))
    req = urllib.request.Request(url, json.dumps({"method": name, "params": [{}]}).encode(),
                                 {"Content-Type": "application/json", "X-Forwarded-For": ip})
    for _ in range(3):
        try:
            r = json.load(urllib.request.urlopen(req, timeout=20)).get("result", {})
            e = r.get("error")
            return name, ("no" if e == "unknownCmd" else "admin" if e == "noPermission" else "client"), e
        except urllib.error.HTTPError as ex:
            if ex.code in (401, 403):
                return name, "admin", f"http {ex.code}"
            if ex.code == 400:
                return name, "no", "http 400"
        except Exception as ex:
            last = str(ex)
    return name, "error", last


with concurrent.futures.ThreadPoolExecutor(32) as ex:
    res = list(ex.map(probe, cands))
out = {"client": sorted(n for n, k, _ in res if k == "client"), "admin": sorted(n for n, k, _ in res if k == "admin"),
       "errors": sorted(n for n, k, _ in res if k == "error")}
print(json.dumps(out, indent=1))
print(f"{len(out['client'])} client methods, {len(out['admin'])} admin-only, {len(out['errors'])} probe errors", file=sys.stderr)
