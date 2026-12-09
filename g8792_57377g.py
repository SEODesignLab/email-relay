import json, re, ssl, socket, subprocess, tempfile, os
import urllib.request as U
import urllib.error as E

OUT={}
UA={"User-Agent":"Mozilla/5.0 (X11; Linux x86_64) Chrome/120 Safari/537.36"}
ctx=ssl.create_default_context(); ctx.check_hostname=False; ctx.verify_mode=ssl.CERT_NONE

def get(url,host=None,timeout=20,limit=20000):
    h=dict(UA)
    if host: h["Host"]=host
    req=U.Request(url,headers=h)
    try:
        r=U.urlopen(req,timeout=timeout,context=ctx); b=r.read(limit)
        return {"status":r.status,"url":r.geturl(),"server":r.headers.get("Server"),"ct":r.headers.get("Content-Type"),
                "title":re.sub(r"\s+"," ",(re.search(r"<title>(.*?)</title>",b.decode("utf-8","replace"),re.S) or [None,""])[1])[:120],
                "body":b.decode("utf-8","replace")}
    except E.HTTPError as e:
        b=e.read(limit)
        return {"status":e.code,"url":url,"server":e.headers.get("Server"),"body":b.decode("utf-8","replace")[:2000]}
    except Exception as e:
        return {"status":None,"url":url,"error":repr(e)}

def cert_info(ip):
    try:
        pem=ssl.get_server_certificate((ip,443),timeout=10)
        fn="/tmp/c_%s.pem"%ip.replace(".","_")
        open(fn,"w").write(pem)
        out=subprocess.run(["openssl","x509","-in",fn,"-noout","-subject","-issuer","-ext","subjectAltName"],capture_output=True,text=True,timeout=15)
        return {"ok":True,"pem_len":len(pem),"info":out.stdout.strip()[:800],"err":out.stderr.strip()[:200]}
    except Exception as e:
        return {"ok":False,"err":repr(e)}

OUT["certs"]={}
OUT["https"]={}
for ip in ["152.236.10.127","64.34.89.247","185.209.179.145","185.209.179.147"]:
    OUT["certs"][ip]=cert_info(ip)
    OUT["https"][ip]={}
    for path,host in [("/",None),("/", "orgo.ai"),("/api/health","orgo.ai"),("/api/health",None),("/v1/models","orgo.ai")]:
        key=path+"|"+str(host)
        r=get("https://"+ip+path,host=host,limit=2500)
        r["body"]=(r.get("body") or "")[:600]
        OUT["https"][ip][key]=r

# full installer
r=get("https://orgo.ai/install.sh",limit=60000)
body=r.pop("body","")
OUT["installer"]={"status":r.get("status"),"len":len(body),"urls":sorted(set(re.findall(r'https?://[^\s"\'<>)]+',body)))[:60],
                  "head":body[:1500]}

with open("g8792_57377g.json","w") as f: json.dump(OUT,f,indent=1)
for ip,c in OUT["certs"].items(): print("CERT",ip,c.get("ok"),(c.get("info") or c.get("err") or "").replace("\n"," | "))
for ip,rs in OUT["https"].items():
    print("IP",ip)
    for k,v in rs.items(): print("  ",k,"->",v.get("status"),v.get("server"),"|",(v.get("title") or "")[:50],"|",(v.get("body") or "")[:100].replace("\n"," "))
print("INSTALLER",OUT["installer"]["status"],OUT["installer"]["len"],OUT["installer"]["urls"][:20])
