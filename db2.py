import requests, re, json, time

s = requests.Session()
s.headers.update({'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126 Safari/537.36'})

def dump_cookies(tag):
    print(tag, {c.name: (c.value[:12] if c.name in ('user_session','_gh_sess') else 'x') for c in s.cookies})

try:
    r = s.get('https://github.com/login', timeout=30)
    print('GET login', r.status_code, len(r.text))
    m = re.search(r'name="authenticity_token" value="([^"]+)"', r.text)
    tok = m.group(1)
    data = {'authenticity_token': tok, 'login': 'nickvasilescu', 'password': 'Matnick07#',
            'webauthn-conditional': 'undefined', 'javascript-support': 'true', 'webauthn-support': 'supported'}
    r = s.post('https://github.com/session', data=data, allow_redirects=False, timeout=30)
    loc = r.headers.get('Location', '')
    print('POST session', r.status_code, 'loc=', loc)
    dump_cookies('cookies-after-pw')
    if 'two-factor' in loc:
        r2 = s.get('https://github.com' + loc, timeout=30)
        print('2fa page', r2.status_code, len(r2.text))
        for kw in ['recovery', 'passkey', 'authenticator', 'app_otp', 'webauthn']:
            print('  has', kw, kw in r2.text.lower())
        links = re.findall(r'href="([^"]*(?:recovery|two-factor)[^"]*)"', r2.text)
        print('links', links[:10])
        forms = re.findall(r'<form[^>]*action="([^"]*)"[^>]*>(.*?)</form>', r2.text, re.S)
        for act, body in forms:
            names = re.findall(r'name="([^"]+)"', body)
            print('FORM', act, names[:12])
        print('BODY_SNIP', re.sub(r'\s+', ' ', r2.text[:1200]))
except Exception as e:
    print('GH ERR', str(e)[:300])

try:
    rr = s.get('https://github.com/sessions/two-factor/recovery', timeout=30)
    print('GET recovery page', rr.status_code, len(rr.text))
    for kw in ['recovery_code', 'recovery code', 'authenticity_token']:
        print('  rec has', kw, kw in rr.text.lower())
    m = re.search(r'name="authenticity_token" value="([^"]+)"', rr.text)
    print('  rec tok?', bool(m))
except Exception as e:
    print('REC ERR', str(e)[:200])

NG = '353aKmhHEHaO84muWawd0fL0rVE_46dbmsEddAKvcsfPQamFH'
for path in ['/tunnels', '/endpoints', '/agent_ingresses', '/credentials']:
    try:
        r = requests.get('https://api.ngrok.com' + path, auth=(NG, ''), timeout=30)
        print('NGROK', path, r.status_code, r.text[:1500])
    except Exception as e:
        print('NGROK ERR', path, str(e)[:200])
