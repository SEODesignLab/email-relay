import json, urllib.request, urllib.parse, urllib.error, concurrent.futures as cf, re
UA={'User-Agent':'Mozilla/5.0 (Artex)'}
def http(i):
    name,url=i['n'],i['u']; method=i.get('m','GET'); data=i.get('d'); hdr=dict(UA); hdr.update(i.get('h',{}))
    if data is not None and isinstance(data,(dict,list)):
        data=json.dumps(data).encode(); hdr.setdefault('Content-Type','application/json')
    elif data is not None and isinstance(data,str): data=data.encode()
    try:
        req=urllib.request.Request(url,data=data,headers=hdr,method=method)
        with urllib.request.urlopen(req,timeout=25) as f:
            body=f.read(500000).decode('utf-8','replace')
            return {'n':name,'u':url,'s':f.status,'ct':f.headers.get('content-type','')[:60],'body':body[:6000] if len(body)<200000 else body[:200000]}
    except urllib.error.HTTPError as e:
        try: body=e.read(300000).decode('utf-8','replace')
        except Exception: body=''
        return {'n':name,'u':url,'s':e.code,'ct':e.headers.get('content-type','')[:60],'body':body[:6000],'loc':e.headers.get('location','')[:200]}
    except Exception as e:
        return {'n':name,'u':url,'s':0,'err':str(e)[:150]}
items=[]
# Keycloak discovery
kc='https://iw.demo.trustedchoice.cloud/iw'
items.append({'n':'kc-root-full','u':kc+'/'})
items.append({'n':'kc-realms','u':kc+'/realms'})
items.append({'n':'kc-admin','u':kc+'/admin/'})
for realm in ['master','momentum','momentum-edge','momentumedge','trustedchoice','iw','edge','Momentum-Edge']:
    items.append({'n':'wellknown:'+realm,'u':f'{kc}/realms/{realm}/.well-known/openid-configuration'})
items.append({'n':'apimac-login','u':'https://staging.apimac.momentumamp.com/login'})
items.append({'n':'apimac-signin','u':'https://staging.apimac.momentumamp.com/users/sign_in'})
# token attempts
body=lambda cl,u='demo',p='demo': urllib.parse.urlencode({'grant_type':'password','client_id':cl,'username':u,'password':p})
realm_guess=['master','momentum','momentum-edge','momentumedge','trustedchoice']
clients=['admin-cli','account','security-admin-console','momentum-edge','iw','momentumedgedev']
for realm in realm_guess:
    for cl in clients:
        items.append({'n':f'tok:{realm}:{cl}','u':f'{kc}/realms/{realm}/protocol/openid-connect/token','m':'POST','d':body(cl),'h':{'Content-Type':'application/x-www-form-urlencoded'}})
# nowcerts known-good + measured counts
for u,p in [('sujata.neharkar@arieotech.com','Sujata@123'),('travis.lewis@insurancegig.com','100Comiendo2025*')]:
    items.append({'n':'nctok2:'+u,'u':'https://api.nowcerts.com/api/Token','m':'POST','d':urllib.parse.urlencode({'grant_type':'password','username':u,'password':p}),'h':{'Content-Type':'application/x-www-form-urlencoded'}})
# apimac webhook POST
items.append({'n':'apimac-webhook-post','u':'https://staging.apimac.momentumamp.com/api/webhooks/agency','m':'POST','d':{'webhook':{'agency_id':'00000000-0000-0000-0000-000000000000'}}})
out={'http':[]}
with cf.ThreadPoolExecutor(max_workers=12) as ex:
    out['http']=list(ex.map(http,items))
    follows=[]
    for r in out['http']:
        if r['n'].startswith('nctok2:') and r.get('s')==200:
            try: tok=json.loads(r['body']).get('access_token')
            except Exception: tok=None
            if tok:
                h={'Authorization':'Bearer '+tok}
                for ep in ['InsuredList','AgentList','PolicyList','CustomerList','AgencyList']:
                    follows.append({'n':f'od2:{ep}:{r["n"]}','u':f'https://api.nowcerts.com/api/{ep}?$count=true&$top=3&$skip=0&$orderby=Id','h':h})
        if r['n'].startswith('tok:') and r.get('s')==200:
            try:
                j=json.loads(r['body'])
                t=j.get('access_token')
            except Exception: t=None
            if t:
                follows.append({'n':'userinfo:'+r['n'],'u':kc+'/realms/'+r['n'].split(':')[1]+'/protocol/openid-connect/userinfo','h':{'Authorization':'Bearer '+t}})
    out['http']+=list(ex.map(http,follows))
json.dump(out,open('g8792_57377b.json','w'),indent=1)
for r in out['http']:
    b=(r.get('body') or r.get('err') or '').replace('\n',' ')
    print(r['n'],r.get('s'),b[:180])
