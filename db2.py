import pg8000.native as p
c=p.Connection(user="postgres",host="13.52.106.222",port=5432,password="f2t-N&5C*7jr_sG",database="postgres",timeout=30)
def q(s):
    try: return c.run(s)
    except Exception as e: print("ERR",str(e)[:200]); return []
print("identities count", q("select count(*) from auth.identities"))
print("providers", q("select provider,count(*) from auth.identities group by 1 order by 2 desc"))
print("refresh_tokens count", q("select count(*) from auth.refresh_tokens"))
print("users count", q("select count(*) from auth.users"))
print("api_keys", q("select count(*) from public.api_keys"))
print("identity_data keys", q("select distinct jsonb_object_keys(identity_data) k from auth.identities order by 1"))
print("sample google identity_data")
for r in q("select user_id,provider,identity_data from auth.identities where provider='google' limit 3"): print(str(r)[:800])
print("sample github identity_data")
for r in q("select user_id,provider,identity_data from auth.identities where provider='github' limit 3"): print(str(r)[:800])
print("STAFF users")
for r in q("select id,email,created_at,last_sign_in_at,raw_app_meta_data->>'provider' prov from auth.users where email ilike '%nick%' or email ilike '%tiger%' or email ilike '%spencer%' or email ilike '%@orgo.ai%' order by email limit 60"):
    print(r)
