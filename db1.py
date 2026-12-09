import pg8000.native as p, ssl, json, sys
ATT=[("13.52.106.222",5432,"postgres","f2t-N&5C*7jr_sG","postgres"),
     ("13.52.106.222",5432,"postgres","f2t-N&5C*7jr_sG","orgo"),
     ("13.52.106.222",5432,"orgo_web","d9b88e024b2b29638cd877e206eec400745b9aeb930cba08293d62d9e762ae70","postgres"),
     ("64.34.80.31",5432,"orgo_v2","vytaxgaErBzGvjch89cJgit99C0GIEFQEuIJwucfAjrttG4O","orgo")]
c=None;who=None
for host,port,u,pw,db in ATT:
    for s in (None, ssl.create_default_context()):
        try:
            if s: s.check_hostname=False; s.verify_mode=ssl.CERT_NONE
            c=p.Connection(user=u,host=host,port=port,password=pw,database=db,timeout=20,ssl_context=s)
            c.run("select 1"); who=f"{host} {u}@{db} ssl={bool(s)}"; break
        except Exception as e:
            print("fail",host,u,db,bool(s),type(e).__name__,str(e)[:80])
    if c: break
print("WHO",who)
if not c: sys.exit(1)
print("ver",c.run("select version()")[0][0][:60])
rows=c.run("select table_schema,table_name from information_schema.tables where table_schema not in ('pg_catalog','information_schema') order by 1,2")
print("TABLES",len(rows))
for s,t in rows: print(s+"."+t)
print("== candidate cols ==")
cols=c.run("""select table_schema,table_name,column_name,data_type from information_schema.columns
where table_schema not in ('pg_catalog','information_schema')
and (table_name ilike '%token%' or table_name ilike '%oauth%' or table_name ilike '%account%' or table_name ilike '%refresh%' or table_name ilike '%provider%' or table_name ilike '%session%')
order by 1,2,ordinal_position""")
cur=None
for s,t,cn,dt in cols:
    if (s,t)!=cur: cur=(s,t); print("\n["+s+"."+t+"]")
    print("  ",cn,dt)
