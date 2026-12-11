"""Hermes V8 read-only monitor. Never reads task logs, prompts or results into responses."""
import os, json, re, hmac, socket, time, threading, logging
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import datetime, timezone

ROOT = Path(os.environ.get('OFFICE_MANIFEST_DIR', '/opt/data/cache/delegation/live'))
TOKEN = os.environ.get('OFFICE_BRIDGE_TOKEN', '')
IDS = ['HR-%03d' % i for i in range(1, 9)]
STATES = {'running':'running','completed':'completed','failed':'failed','error':'failed','cancelled':'cancelled','canceled':'cancelled','pending':'queued','queued':'queued','timeout':'failed','timed_out':'failed','interrupted':'interrupted'}
LOCK = threading.Lock()
CACHE = (0, None)
# A previous container's unfinished manifest is not reliable evidence of live work.
def container_started():
    try:
        fields = Path('/proc/1/stat').read_text().rsplit(')',1)[1].split()
        ticks = int(fields[19]); hz = os.sysconf('SC_CLK_TCK')
        boot = next(int(line.split()[1]) for line in Path('/proc/stat').read_text().splitlines() if line.startswith('btime '))
        return boot + ticks/hz
    except (OSError, ValueError, IndexError, StopIteration): return None
BOOT = container_started()
def epoch(value):
    try:
        if isinstance(value,(int,float)) and not isinstance(value,bool): n=float(value)
        elif isinstance(value,str):
            try: n=float(value)
            except ValueError:
                dt=datetime.fromisoformat(value.replace('Z','+00:00'))
                n=dt.replace(tzinfo=timezone.utc).timestamp() if dt.tzinfo is None else dt.timestamp()
        else: return None
        return n if 0<n<time.time()+86400 else None
    except (ValueError,OverflowError,OSError): return None

def scan():
    now=time.time(); rows=[]; skipped=0; readable=0; limited=False
    available=ROOT.is_dir()
    if available:
        try:
            # Read newest manifests first. Bound per-request work and file size.
            paths=[]
            for p in ROOT.glob('deleg_*/manifest.json'):
                try:
                    if p.is_symlink() or p.parent.is_symlink(): continue
                    paths.append((p.stat().st_mtime,p))
                except OSError: skipped+=1
            paths.sort(key=lambda item:item[0],reverse=True)
            limited=len(paths)>500
            for modified,p in paths[:500]:
                try:
                    with p.open('rb') as f: raw=f.read(2_000_001)
                    if len(raw)>2_000_000: raise ValueError('large manifest')
                    m=json.loads(raw)
                    if not isinstance(m,dict) or not isinstance(m.get('tasks'),list): raise ValueError('schema')
                    readable+=1
                    start=epoch(m.get('started')) or modified
                    for i,t in enumerate(m['tasks'][:200]):
                        if not isinstance(t,dict): continue
                        match=re.match(r'^\[(HR-00[1-8])\]',str(t.get('goal','')))
                        if not match: continue
                        state=STATES.get(str(t.get('status','')).lower(),'unknown')
                        if state in ('running','queued') and (m.get('completed') or (BOOT and modified<BOOT-2)):
                            state='unknown'
                        index=t.get('index',i)
                        if not isinstance(index,int) or isinstance(index,bool): index=i
                        # Do not expose free-text delegation ids, goals, logs, results or reasoning.
                        import hashlib
                        key=hashlib.sha256((p.parent.name+':'+str(index)).encode()).hexdigest()[:20]
                        end=epoch(t.get('completed'))
                        rows.append({'id':key,'worker':match[1],'state':state,'started':start,'updated':end or modified,'completed':end,'source':'delegation'})
                except (OSError,ValueError,TypeError,AttributeError): skipped+=1
        except OSError: available=False
    rows.sort(key=lambda r:(r['started'],r['updated'],r['id']),reverse=True)
    statuses=dict.fromkeys(IDS,'idle' if available and readable and not skipped and not limited else 'unknown')
    seen=set()
    for r in rows:
        w=r['worker']
        if w not in seen: statuses[w]=r['state'];seen.add(w)
    for r in rows:
        if r['state']=='running': statuses[r['worker']]='running'
        elif r['state']=='queued' and statuses[r['worker']]!='running': statuses[r['worker']]='queued'
    active=sum(r['state']=='running' for r in rows)
    statuses['MGR-001']='coordinating' if active else 'unknown'
    return {'version':8,'observed_at':now,'data_available':available and readable>0,'manifest_directory':available,'readable_manifests':readable,'skipped_manifests':skipped,'scan_limited':limited,'statuses':statuses,'active_tasks':active,'manager_evidence':'inferred_from_active_delegation' if active else 'not_observed','events':rows[:100]}

def snapshot():
    global CACHE
    with LOCK:
        if CACHE[1] is None or time.monotonic()-CACHE[0]>=1:
            CACHE=(time.monotonic(),scan())
        return CACHE[1]

class Handler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup(); self.connection.settimeout(8)
    def log_message(self,*args): pass
    def reply(self,code,data):
        body=json.dumps(data,allow_nan=False,separators=(',',':')).encode()
        self.send_response(code);self.send_header('Content-Type','application/json');self.send_header('Cache-Control','no-store');self.send_header('Content-Length',str(len(body)));self.end_headers()
        try: self.wfile.write(body)
        except (BrokenPipeError,ConnectionResetError,TimeoutError): pass
    def authorized(self):
        return bool(TOKEN) and hmac.compare_digest(self.headers.get('Authorization','').encode(),('Bearer '+TOKEN).encode())
    def do_GET(self):
        if not self.authorized(): return self.reply(401,{'error':'unauthorized'})
        if self.path in ('/status','/snapshot'): return self.reply(200,snapshot())
        if self.path=='/health': return self.reply(200,{'ok':True,'version':8,'mode':'read-only'})
        return self.reply(404,{'error':'not found'})
    def do_POST(self):
        if not self.authorized(): return self.reply(401,{'error':'unauthorized'})
        return self.reply(405,{'error':'read-only; use Telegram'})

class Server(ThreadingHTTPServer):
    address_family=socket.AF_INET6
    daemon_threads=True
    def server_bind(self):
        self.socket.setsockopt(socket.IPPROTO_IPV6,socket.IPV6_V6ONLY,0)
        super().server_bind()

if __name__=='__main__':
    if not TOKEN: raise SystemExit('OFFICE_BRIDGE_TOKEN missing')
    port=int(os.environ.get('OFFICE_BRIDGE_PORT','8765'))
    with Server(('::',port),Handler) as server:
        print('Office Bridge V8 read-only listening on port',port,flush=True)
        server.serve_forever()
