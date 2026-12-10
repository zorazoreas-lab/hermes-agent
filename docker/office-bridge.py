import os, json, re, hmac, socket
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = Path('/opt/data/cache/delegation/live')
TOKEN = os.environ.get('OFFICE_BRIDGE_TOKEN', '')
IDS = ['HR-%03d' % i for i in range(1,9)]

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
        if not ROOT.is_dir(): return self.reply(503,{'error':'manifest directory unavailable'})
        self.reply(200,{'statuses':statuses()})
    def do_POST(self):
        if not self.authorized(): return self.reply(401,{'error':'unauthorized'})
        self.reply(501,{'error':'read-only bridge'})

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
