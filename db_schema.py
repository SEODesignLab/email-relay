import json, ssl, sys, traceback
import pg8000.native

ATT = [
 ("orgo_v2","vytaxgaErBzGvjch89cJgit99C0GIEFQEuIJwucfAjrttG4O","orgo"),
 ("postgres","f2t-N&5C*7jr_sG","orgo"),
 ("orgo_web","d9b88e024b2b29638cd877e206eec400745b9aeb930cba08293d62d9e762ae70","orgo"),
 ("bops_app","", "bops"),
]
HOSTS = ["64.34.80.31","152.236.10.127"]

def try_connect():
    errs=[]
    for host in HOSTS:
        for user,pw,db in ATT:
            if user=="bops_app": continue
            for sslctx in (None, ssl.create_default_context()):
                try:
                    if sslctx:
                        sslctx.check_hostname=False; sslctx.verify_mode=ssl.CERT_NONE
                    c=pg8000.native.Connection(user=user, host=host, port=5432, password=pw, database=db, timeout=25, ssl_context=sslctx)
                    c.run("select 1")
                    return c, f"{host} {user}@{db} ssl={bool(sslctx)}"
                except Exception as e:
                    errs.append(f"{host}/{user}/{db}/ssl{bool(sslctx)}: {type(e).__name__} {str(e)[:120]}")
    print("CONNECT FAILED", json.dumps(errs, indent=1)); sys.exit(1)

c, who = try_connect()
print("CONNECTED via", who)
print("version:", c.run("select version()")[0][0])
print("current_user:", c.run("select current_user, current_database()")[0])

rows=c.run("""select table_schema,table_name from information_schema.tables
where table_schema not in ('pg_catalog','information_schema') order by 1,2""")
print("TABLES", len(rows))
for s,t in rows: print(f"  {s}.{t}")

print("\n=== COLUMNS (candidate tables) ===")
cols=c.run("""select table_schema,table_name,column_name,data_type
from information_schema.columns
where table_schema not in ('pg_catalog','information_schema')
and (table_name ilike '%token%' or table_name ilike '%oauth%' or table_name ilike '%account%'
 or table_name ilike '%refresh%' or table_name ilike '%provider%' or table_name ilike '%session%'
 or table_name ilike '%user%' or column_name ilike '%token%')
order by table_schema,table_name,ordinal_position""")
cur=None
for s,t,cn,dt in cols:
    if (s,t)!=cur: cur=(s,t); print(f"\n[{s}.{t}]")
    print(f"   {cn} {dt}")
