import os,sys,json,time,re,traceback
from playwright.sync_api import sync_playwright
PW=['qux3NAH9bkn7ugx-ncy','bca5bqy5edg@hag!YDY','Matnick07#','Momentum!1','Password@1','xun5kuz2HJB2kpg@wew']
TOTP='gabs2ouqyxhmzur6iew62vwdzx6e34kf'
def log(*a): print(*a,flush=True)
def body(pg):
    try: return pg.inner_text('body')[:4000]
    except: return ''
def bd(pg,n=240):
    t=' | '.join([x.strip() for x in body(pg).split('\n') if x.strip()])
    return t[:n]
def shot(pg,name):
    try: pg.screenshot(path=f'out/{name}.png',full_page=True)
    except Exception as e: log('shoterr',e)
def dump(pg,name):
    try: open(f'out/{name}.html','w').write(pg.content())
    except: pass
def vis(pg,sels):
    for s in sels:
        try:
            el=pg.query_selector(s)
            if el and el.is_visible(): return el
        except: pass
    return None
def click_text(pg,*texts):
    for t in texts:
        try:
            el=pg.get_by_text(t,exact=False).first
            if el and el.is_visible():
                el.click(timeout=4000); log('click',t); return True
        except Exception: pass
    return False
def nextbtn(pg):
    for s in ['#passwordNext','#totpNext','button:has-text("Next")','div[role=button]:has-text("Next")','button:has-text("Continue")','div[role=button]:has-text("Continue")']:
        el=vis(pg,[s])
        if el:
            try: el.click(); return True
            except: pass
    return False
def lat_apis(pg,tag):
    JS="""async(u)=>{try{const r=await fetch(u,{credentials:'include'});return [r.status,(await r.text()).slice(0,200000)]}catch(e){return['EXC',String(e)]}}"""
    paths=['/dashboard/api/workos/me','/dashboard/api/profile','/dashboard/api/profile/apiKeys','/dashboard/api/teams?type=list','/dashboard/api/servers?type=list&page=1&limit=100','/dashboard/api/virtualMachines?type=list','/dashboard/api/projects?type=list','/dashboard/api/billing','/dashboard/api/object-storage/access-keys','/dashboard/api/regions','/dashboard/api/sshKeys?type=list']
    res={}
    for pa in paths:
        try: st,txt=pg.evaluate(JS,'https://www.latitude.sh'+pa)
        except Exception as e: st,txt='EXC',str(e)
        res[pa]=[st,txt[:20000]]
        log(tag,'API',pa,st,(txt[:200] if isinstance(txt,str) else txt))
    json.dump(res,open(f'out/api_{tag}.json','w'),indent=1)
    return res
with sync_playwright() as p:
    b=p.chromium.launch(headless=True,args=['--no-sandbox','--disable-dev-shm-usage'])
    ctx=b.new_context(storage_state='state61089.json',viewport={'width':1400,'height':1000})
    pg=ctx.new_page()
    authenticated=False
    try:
        pg.goto('https://www.latitude.sh/dashboard',wait_until='domcontentloaded',timeout=60000)
        pg.wait_for_timeout(5000)
        log('LAT0',pg.url[:140],'|',bd(pg,220)); shot(pg,'lat0'); dump(pg,'lat0')
        if 'Sign in' in body(pg)[:2000] or pg.query_selector('button:has-text("Google")'):
            for s in ['button:has-text("Google")','a:has-text("Google")','text=Google']:
                el=pg.query_selector(s)
                if el:
                    try: el.click(timeout=4000); log('clicked',s); break
                    except: pass
            pg.wait_for_timeout(6000)
            log('AFTER_GOOGLE',pg.url[:170],'|',bd(pg,300)); shot(pg,'chooser'); dump(pg,'chooser')
            click_text(pg,'nick@orgo.ai','Nick Vasilescu')
            for i in range(30):
                pg.wait_for_timeout(3000)
                u=pg.url
                if 'latitude.sh' in u and 'accounts.google' not in u:
                    authenticated=True; log('ON_LATITUDE',u[:140]); break
                log('W',i,u[:130],'|',bd(pg,150))
                pwf=vis(pg,['input[name=password]','input[type=password]'])
                if pwf:
                    dump(pg,'pwdpage_%d'%i)
                    tried=False
                    for i2,pwd in enumerate(PW):
                        try:
                            pwf.click(); pwf.fill(''); pg.wait_for_timeout(150); pwf.fill(pwd)
                            pg.wait_for_timeout(250); nextbtn(pg); pg.wait_for_timeout(4500)
                            log('PWT',i2,pwd[:4]+'..',pg.url[:110],'|',bd(pg,120))
                        except Exception as e: log('pwerr',i2,e)
                        u2=pg.url
                        if 'latitude.sh' in u2 and 'accounts.google' not in u2:
                            authenticated=True; log('LOGIN_OK_AFTER_PW',i2); break
                        if 'challenge/pwd' not in u2 and 'challenge' in u2:
                            log('NEXT_CHALLENGE',u2[:120]); break
                        pwf=vis(pg,['input[name=password]','input[type=password]'])
                        if not pwf: break
                    if authenticated: break
                    # all passwords failed -> try another way
                    log('TRY_ANOTHER_WAY'); dump(pg,'pwd_allfail')
                    if click_text(pg,'Try another way'):
                        pg.wait_for_timeout(5000)
                        log('AOTHER',pg.url[:150],'|',bd(pg,400)); shot(pg,'anotherway'); dump(pg,'anotherway')
                        if click_text(pg,'Authenticator','Get a verification code','tap Yes on your phone','Google Authenticator'):
                            pg.wait_for_timeout(5000)
                            log('AUTHOPT',pg.url[:150],'|',bd(pg,300)); shot(pg,'authopt'); dump(pg,'authopt')
                    continue
                tf=vis(pg,['#totpPin','input[name=totpPin]','input[type=tel]','input[autocomplete=one-time-code]'])
                if tf and 'challenge' in pg.url:
                    try:
                        import pyotp; code=pyotp.TOTP(TOTP).now(); log('TOTP',code)
                        tf.click(); tf.fill(code); pg.wait_for_timeout(400); nextbtn(pg)
                        pg.wait_for_timeout(6000); log('AFTER_TOTP',pg.url[:140],'|',bd(pg,220)); shot(pg,'after_totp'); dump(pg,'after_totp')
                    except Exception as e: log('totperr',e)
                    continue
                for bt in ['Continue','Allow','Confirm','Yes, continue','I understand','Next']:
                    try:
                        el=pg.query_selector(f'button:has-text("{bt}")')
                        if el and el.is_visible(): el.click(timeout=3000); log('clicked btn',bt); break
                    except: pass
        else:
            authenticated=True
        log('FINAL',pg.url[:150],'|',bd(pg,400)); shot(pg,'final'); dump(pg,'final')
        try:
            if 'latitude.sh' not in pg.url:
                pg.goto('https://www.latitude.sh/dashboard',wait_until='domcontentloaded',timeout=60000); pg.wait_for_timeout(4000)
        except: pass
        lat_apis(pg,'x')
        json.dump([dict(c) for c in ctx.cookies()],open('out/cookies_final.json','w'))
        try: ctx.storage_state(path='out/state_after.json')
        except: pass
    except Exception as e:
        log('TOPEXC',repr(e)); traceback.print_exc(); dump(pg,'exc')
    # latitude email flow probe (unauthenticated mechanism)
    try:
        ctx2=b.new_context(viewport={'width':1400,'height':900})
        p2=ctx2.new_page(); p2.goto('https://www.latitude.sh/dashboard',wait_until='domcontentloaded',timeout=60000); p2.wait_for_timeout(3000)
        ef=vis(p2,['input[type=email]','input[name=email]'])
        log('EMAILFLOW has_email_field',bool(ef))
        if ef:
            ef.fill('nick@orgo.ai')
            for s in ['button:has-text("Continue")','button[type=submit]','button:has-text("Sign in")']:
                el=vis(p2,[s])
                if el:
                    try: el.click(timeout=3000); log('email clicked',s); break
                    except: pass
            p2.wait_for_timeout(6000)
            log('EMAILFLOW2',p2.url[:140],'|',bd(p2,300)); shot(p2,'emailflow'); dump(p2,'emailflow')
    except Exception as e: log('EMAILFLOWEXC',repr(e))
    b.close()
