import os,sys,json,time,re
from playwright.sync_api import sync_playwright
PW=['qux3NAH9bkn7ugx-ncy','xun5kuz2HJB2kpg@wew','Momentum!1','Artex39912!xQz']
TOTP='gabs2ouqyxhmzur6iew62vwdzx6e34kf'
def log(*a):
    print(*a,flush=True)
def bd(pg,n=200):
    try: return ' | '.join([x.strip() for x in pg.inner_text('body')[:3000].split('\n') if x.strip()][:12])[:n]
    except: return ''
def shot(pg,name):
    try: pg.screenshot(path=f'out/{name}.png',full_page=True)
    except Exception as e: log('shoterr',e)
def vis(pg,sels):
    for s in sels:
        try:
            el=pg.query_selector(s)
            if el and el.is_visible(): return el
        except: pass
    return None
with sync_playwright() as p:
    b=p.chromium.launch(headless=True,args=['--no-sandbox','--disable-dev-shm-usage'])
    ctx=b.new_context(storage_state='state61089.json',viewport={'width':1400,'height':1000})
    pg=ctx.new_page()
    pg.goto('https://myaccount.google.com/',wait_until='domcontentloaded',timeout=60000)
    pg.wait_for_timeout(4000)
    log('MYACCT',pg.url[:120],'|',bd(pg,160)); shot(pg,'g_acct')
    pg.goto('https://www.latitude.sh/dashboard',wait_until='domcontentloaded',timeout=60000)
    pg.wait_for_timeout(5000)
    log('LAT0',pg.url[:120],'|',bd(pg,200)); shot(pg,'lat0')
    if 'Sign in' in bd(pg,3000) or pg.query_selector('text=Google'):
        for s in ['button:has-text("Google")','text=Google','a:has-text("Google")']:
            el=pg.query_selector(s)
            if el:
                try: el.click(); log('clicked',s); break
                except: pass
        pg.wait_for_timeout(6000)
        log('AFTER_GOOGLE',pg.url[:160],'|',bd(pg,260)); shot(pg,'chooser')
        # account chooser
        for t in ['nick@orgo.ai','Nick Vasilescu','Continue']:
            try:
                el=pg.get_by_text(t).first
                if el and el.is_visible(): el.click(timeout=4000); log('clicked acct',t); break
            except Exception as e: pass
        for i in range(24):
            pg.wait_for_timeout(3000)
            u=pg.url; log('W',i,u[:130],'|',bd(pg,140))
            if 'latitude.sh' in u and 'accounts.google' not in u:
                break
            pwf=vis(pg,['input[name=password]','input[type=password]'])
            if pwf:
                for i2,pwd in enumerate(PW):
                    try:
                        pwf.click(); pwf.fill(''); pwf.fill(pwd); pg.wait_for_timeout(300)
                        nb=vis(pg,['#passwordNext','button:has-text("Next")','div[role=button]:has-text("Next")'])
                        if nb: nb.click()
                        pg.wait_for_timeout(4000)
                        if 'Wrong password' in bd(pg,400): log('wrongpw',i2); pwf=vis(pg,['input[name=password]']); continue
                        log('pw tried',i2,pg.url[:110]); break
                    except Exception as e: log('pwerr',e)
                shot(pg,'after_pw'); continue
            tf=vis(pg,['#totpPin','input[name=totpPin]','input[type=tel]'])
            if tf and 'challenge' in pg.url:
                try:
                    import pyotp; code=pyotp.TOTP(TOTP).now()
                    tf.click(); tf.fill(code); pg.wait_for_timeout(400)
                    nb=vis(pg,['#totpNext','button:has-text("Next")','div[role=button]:has-text("Next")'])
                    if nb: nb.click()
                    log('totp sent'); pg.wait_for_timeout(5000); shot(pg,'after_totp')
                except Exception as e: log('totperr',e)
                continue
            for bt in ['Continue','Allow','Confirm','Yes, continue','I understand']:
                try:
                    el=pg.query_selector(f'button:has-text("{bt}")')
                    if el and el.is_visible(): el.click(); log('clicked btn',bt); break
                except: pass
    log('FINAL',pg.url[:150],'|',bd(pg,300)); shot(pg,'final')
    json.dump([dict(c) for c in ctx.cookies()],open('out/cookies_final.json','w'))
    JS="""async(u)=>{try{const r=await fetch(u,{credentials:'include'});return [r.status,(await r.text()).slice(0,200000)]}catch(e){return['EXC',String(e)]}}"""
    paths=['/dashboard/api/workos/me','/dashboard/api/profile','/dashboard/api/profile/apiKeys','/dashboard/api/teams?type=list','/dashboard/api/servers?type=list&page=1&limit=100','/dashboard/api/virtualMachines?type=list','/dashboard/api/projects?type=list','/dashboard/api/billing','/dashboard/api/object-storage/access-keys','/dashboard/api/regions','/dashboard/api/sshKeys?type=list']
    res={}
    for pa in paths:
        st,txt=pg.evaluate(JS,'https://www.latitude.sh'+pa)
        res[pa]=[st,txt[:5000]]
        log('API',pa,st,txt[:160]);
    json.dump(res,open('out/api.json','w'),indent=1)
    b.close()
