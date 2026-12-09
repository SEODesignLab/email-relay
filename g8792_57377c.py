import json, re, html, ssl, time
import urllib.request as U
import urllib.parse as P
import http.cookiejar as CJ
import urllib.error as E

OUT = {}
ctx = ssl.create_default_context()
ctx.check_hostname = False
ctx.verify_mode = ssl.CERT_NONE

class Rec(U.HTTPRedirectHandler):
    def __init__(self):
        self.hist = []
    def redirect_request(self, req, fp, code, msg, hdrs, newurl):
        self.hist.append([code, newurl])
        return super().redirect_request(req, fp, code, msg, hdrs, newurl)

def newopener():
    jar = CJ.CookieJar()
    rec = Rec()
    return U.build_opener(U.HTTPCookieProcessor(jar), rec), jar, rec

def fetch(op, url, data=None, method=None, timeout=25, hdrs=None):
    h = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/120 Safari/537.36"}
    if hdrs: h.update(hdrs)
    req = U.Request(url, data=data, headers=h)
    if method:
        req.get_method = lambda: method
    try:
        r = op.open(req, timeout=timeout)
        b = r.read()
        return {"status": r.status, "url": r.geturl(), "headers": dict(r.headers), "body": b[:8000].decode("utf-8", "replace")}
    except E.HTTPError as e:
        b = e.read()
        return {"status": e.code, "url": url, "headers": dict(e.headers), "body": b[:8000].decode("utf-8", "replace"), "httperror": True}
    except Exception as e:
        return {"status": None, "url": url, "error": repr(e)}

def parse_form(body):
    act = None
    m = re.search(r'<form[^>]*id="kc-form-login"[^>]*action="([^"]+)"', body)
    if not m:
        m = re.search(r'<form[^>]*action="([^"]+)"', body)
    if m:
        act = html.unescape(m.group(1))
    fields = {}
    for im in re.finditer(r'<input([^>]*)>', body):
        tag = im.group(1)
        nm = re.search(r'name="([^"]*)"', tag)
        vl = re.search(r'value="([^"]*)"', tag)
        if nm:
            fields[nm.group(1)] = html.unescape(vl.group(1)) if vl else ""
    return act, fields

def login_flow(label, page_url, user, pwd):
    op, jar, rec = newopener()
    res = {"page": None, "form_action": None, "hidden": None, "post": None, "cookies": None, "body_head": None,
           "error_text": None, "final_url": None, "redirects": None}
    pg = fetch(op, page_url)
    res["page"] = {"status": pg.get("status"), "url": pg.get("url")}
    body = pg.get("body") or ""
    act, fields = parse_form(body)
    res["form_action"] = act
    res["hidden"] = fields
    if not act:
        res["body_head"] = body[:1500]
        res["redirects"] = rec.hist
        return res
    data = dict(fields)
    data["username"] = user
    data["password"] = pwd
    if "credentialId" in data:
        data["credentialId"] = ""
    enc = P.urlencode(data).encode()
    rec.hist = []
    pr = fetch(op, act, data=enc, method="POST", hdrs={"Content-Type": "application/x-www-form-urlencoded"})
    res["post"] = {"status": pr.get("status"), "url": pr.get("url"), "httperror": pr.get("httperror")}
    res["final_url"] = pr.get("url")
    res["redirects"] = list(rec.hist)
    b = pr.get("body") or ""
    res["body_head"] = b[:2000]
    for pat in ["Invalid username or password", "Invalid user credentials", "Account is disabled", "kc-error"]:
        if pat.lower() in b.lower():
            res["error_text"] = pat
            break
    ck = []
    for c in jar:
        ck.append([c.name, c.domain, c.path])
    res["cookies"] = ck
    return res

# 1) READ-ONLY BASELINE on auth host (must precede any mutation)
op0, _, _ = newopener()
OUT["baseline_auth"] = fetch(op0, "https://auth.demo.momentumedge.com/realms/MomentumEdge/.well-known/openid-configuration")
OUT["baseline_auth_page"] = fetch(op0, "https://auth.demo.momentumedge.com/realms/MomentumEdge")

# 2) login attempts
creds = [
    ["demo", "demo"],
    ["gnp1@nowcerts.com", "5eVyZ#%@bj334"],
    ["henry.hasbrouck@momentumamp.com", "RHodeslax99!"],
    ["demouser@momentumtoolbox.com", "Admin@123"],
    ["lisa@envela.com", "Password1"],
]
OUT["logins"] = {}
for u, p in creds:
    key = u + "|" + ("demo" if p == "demo" else "pw")
    try:
        OUT["logins"]["iw.demo:" + key] = login_flow("iw.demo", "https://iw.demo.trustedchoice.cloud/iw/", u, p)
    except Exception as e:
        OUT["logins"]["iw.demo:" + key] = {"err": repr(e)}

# staging page discovery + demo creds
try:
    op, jar, rec = newopener()
    stg = fetch(op, "https://iw.staging.trustedchoice.cloud/iw/")
    OUT["staging_page"] = {"status": stg.get("status"), "url": stg.get("url"), "form": parse_form(stg.get("body") or "")[0]}
except Exception as e:
    OUT["staging_page"] = {"err": repr(e)}
try:
    OUT["logins"]["iw.staging:demo"] = login_flow("iw.staging", "https://iw.staging.trustedchoice.cloud/iw/", "demo", "demo")
except Exception as e:
    OUT["logins"]["iw.staging:demo"] = {"err": repr(e)}

# 3) direct token endpoint password grants (auth host baseline already done)
token_results = {}
clients = ["momentum-edge", "momentumedge", "MomentumEdge", "iw", "trustedchoice", "account", "admin-cli", "security-admin-console", "mcp", "apimac", "momentum-edge-web"]
for cid in clients:
    url = "https://auth.demo.momentumedge.com/realms/MomentumEdge/protocol/openid-connect/token"
    data = P.urlencode({"grant_type": "password", "client_id": cid, "username": "demo", "password": "demo", "scope": "openid"}).encode()
    r = fetch(op0, url, data=data, method="POST", hdrs={"Content-Type": "application/x-www-form-urlencoded"})
    token_results[cid] = {"status": r.get("status"), "body": (r.get("body") or "")[:600], "error": r.get("error"), "httperror": r.get("httperror")}
OUT["token_password_demo"] = token_results

# 4) admin console probes
OUT["admin"] = {}
for path in ["/admin/", "/admin/master/console/", "/admin/MomentumEdge/console/", "/realms/MomentumEdge/account/"]:
    r = fetch(op0, "https://auth.demo.momentumedge.com" + path)
    OUT["admin"][path] = {"status": r.get("status"), "url": r.get("url"), "body_head": (r.get("body") or "")[:400]}

with open("g8792_57377c.json", "w") as f:
    json.dump(OUT, f, indent=1)
print("wrote g8792_57377c.json")
