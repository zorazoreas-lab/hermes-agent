import os, json, re, hmac, socket, threading
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
from uuid import uuid4
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = Path('/opt/data/cache/delegation/live')
TOKEN = os.environ.get('OFFICE_BRIDGE_TOKEN', '')
IDS = ['HR-%03d' % i for i in range(1,9)]

SLOTS = threading.BoundedSemaphore(2)

def api_key():
    return os.environ.get("API_SERVER_KEY", "")

def statuses():
    result = dict.fromkeys(IDS, 'idle')
    latest = {}
    active = set()
    for p in ROOT.glob('deleg_*/manifest.json'):
        try:
            m = json.loads(p.read_text())
            stamp = str(m.get('started', ''))
            for t in m.get('tasks', []):
                match = re.match(r'^\[(HR-00[1-8])\]', str(t.get('goal','')))
                if not match: continue
                wid = match[1]
                raw = str(t.get('status','')).lower()
                state = {'running':'running','completed':'completed','failed':'failed','error':'failed','cancelled':'failed','pending':'idle','queued':'idle'}.get(raw,'unknown')
                if state == 'running' and m.get('completed'): state = 'unknown'
                if state == 'running': active.add(wid)
                if wid not in latest or stamp >= latest[wid][0]: latest[wid] = (stamp,state)
        except (OSError, ValueError, TypeError, AttributeError):
            continue
    for wid, (_,state) in latest.items(): result[wid] = state
    for wid in active: result[wid] = 'running'
    result['MGR-001'] = 'unknown'
    return result

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def reply(self,code,data):
        body=json.dumps(data).encode(); self.send_response(code); self.send_header('Content-Type','application/json'); self.send_header('Cache-Control','no-store'); self.send_header('Content-Length',str(len(body))); self.end_headers(); self.wfile.write(body)
    def authorized(self):
        return bool(TOKEN) and hmac.compare_digest(self.headers.get('Authorization','').encode(), ('Bearer '+TOKEN).encode())
    def do_GET(self):
        if not self.authorized(): return self.reply(401,{'error':'unauthorized'})
        if self.path != '/status': return self.reply(404,{'error':'not found'})
        if not ROOT.is_dir(): return self.reply(200, {'statuses':dict.fromkeys(IDS + ['MGR-001'], 'unknown'), 'data_available':False})
        self.reply(200,{'statuses':statuses()})
    def do_POST(self):
        if not self.authorized(): return self.reply(401,{'error':'unauthorized'})
        if self.path not in ('/chat','/task'): return self.reply(404,{'error':'not found'})
        try:
            n = int(self.headers.get('Content-Length','0'))
            if not 0 < n <= 32768: return self.reply(413,{'error':'invalid body size'})
            d = json.loads(self.rfile.read(n))
            if not isinstance(d,dict): raise ValueError()
            text = d.get('text') if self.path == '/chat' else d.get('goal',d.get('task'))
            worker = d.get('worker','MGR-001')
            if not isinstance(text,str) or not 0 < len(text.strip()) <= 4000 or worker not in IDS + ['MGR-001']: raise ValueError()
        except (ValueError,TypeError): return self.reply(400,{'error':'invalid request'})
        key = api_key()
        if not key: return self.reply(503,{'error':'API_SERVER_KEY not configured in bridge environment'})
        if not SLOTS.acquire(blocking=False): return self.reply(429,{'error':'busy'})
        try:
            if self.path == '/chat':
                route = '/v1/chat/completions'
                payload = {'model':'hermes-agent','stream':False,'messages':[{'role':'system','content':'Anda Manager AI Office. Jawab dalam Bahasa Melayu. Jangan dedahkan rahsia. Chat ini tidak mempunyai sejarah sesi.'},{'role':'user','content':text}]}
            else:
                route = '/v1/runs'
                instruction = 'Gunakan delegate_task sebenar. Setiap goal mesti bermula dengan ID pekerja [HR-00x]. '
                if worker != 'MGR-001': instruction += 'Agihkan kepada '+worker+' dengan goal bermula ['+worker+']. '
                payload = {'model':'hermes-agent','session_id':str(uuid4()),'input':instruction+text}
            req = Request('http://127.0.0.1:8642'+route,data=json.dumps(payload).encode(),headers={'Authorization':'Bearer '+key,'Content-Type':'application/json'},method='POST')
            with urlopen(req,timeout=110) as r:
                raw = json.loads(r.read(2097152))
                if self.path == '/chat':
                    self.reply(200,{'message':raw['choices'][0]['message']['content']})
                else:
                    self.reply(202,{'run_id':raw['run_id'],'status':raw.get('status','started'),'message':'Arahan diterima oleh Hermes; semak status pekerja.'})
        except HTTPError as e: self.reply(502,{'error':'Hermes API rejected request','upstream_status':e.code})
        except (OSError,ValueError,KeyError,IndexError,TypeError): self.reply(502,{'error':'Hermes API unavailable or invalid response'})
        finally: SLOTS.release()

class Server(ThreadingHTTPServer):
    address_family=socket.AF_INET6
    def server_bind(self):
        self.socket.setsockopt(socket.IPPROTO_IPV6,socket.IPV6_V6ONLY,0)
        super().server_bind()

if __name__ == '__main__':
    if not TOKEN: raise SystemExit('OFFICE_BRIDGE_TOKEN missing')
    port=int(os.environ.get('OFFICE_BRIDGE_PORT','8765'))
    with Server(('::',port),Handler) as server:
        print('Office Bridge listening on port',port,flush=True)
        server.serve_forever()
