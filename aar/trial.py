"""agent-action-runtime 1.1.0 against a payment server in another process (real HTTP on 127.0.0.1, fake money).
The server counts commits itself. Ten runs per case. Usage: python trial.py"""
import asyncio, json, subprocess, sys, threading, time, urllib.error, urllib.request, uuid
from collections import Counter, defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

if sys.argv[1:2] == ["server"]:
    DONE, LOCK = defaultdict(int), threading.Lock()

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a): pass
        def say(self, obj):
            b = json.dumps(obj).encode()
            self.send_response(200); self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)
        def do_GET(self):                                   # /op  -> number of commits for this operation
            with LOCK: n = DONE.get(self.path[1:], 0)
            self.say({"commits": n})
        def do_POST(self):                                  # /op?commit_after&answer_after
            op, q = self.path[1:].split("?"); commit, answer = map(float, q.split("&"))
            time.sleep(commit)
            with LOCK: DONE[op] += 1
            time.sleep(answer)
            try: self.say({"ok": True})
            except OSError: pass

    s = ThreadingHTTPServer(("127.0.0.1", 0), H); print(s.server_port, flush=True); s.serve_forever()

from action_runtime import ReconciliationOutcome as O, ReconciliationResult as R, action, execute_with_operation_id

srv = subprocess.Popen([sys.executable, __file__, "server"], stdout=subprocess.PIPE, text=True)
URL = f"http://127.0.0.1:{int(srv.stdout.readline())}/"


def call(path, post=False):
    with urllib.request.urlopen(urllib.request.Request(URL + path, method="POST" if post else "GET"), timeout=10) as r:
        return json.load(r)


async def commits(op): return (await asyncio.to_thread(call, op))["commits"]


async def post(op, commit, answer):
    """asyncio socket client: a cancelled call really closes the connection, the server carries on."""
    host, port = "127.0.0.1", int(URL.rsplit(":", 1)[1][:-1])
    rd, wr = await asyncio.open_connection(host, port)
    try:
        wr.write(f"POST /{op}?{commit}&{answer} HTTP/1.0\r\nHost: x\r\n\r\n".encode()); await wr.drain()
        return (await rd.read()).decode().splitlines()[0]
    finally:
        wr.close()


async def one(commit, answer, look, cancel=None, **cfg):
    op = uuid.uuid4().hex
    async def reconcile(*a): return look(await commits(op))
    @action(name="pay", timeout=0.3, reconcile=reconcile if look else None, **cfg)
    async def pay(amount): return await post(op, commit, answer)
    try:
        run = execute_with_operation_id(pay, op, 100)
        rec = await (asyncio.wait_for(run, cancel) if cancel else run)
        said = rec.status.value + (", id kept" if rec.operation_id == op else ", id LOST")
    except BaseException as e:
        said = f"{type(e).__name__}, no receipt"
    await asyncio.sleep(1.6)                                # let late commits land
    return f"{await commits(op)} payment(s) | {said}"

RETRY = dict(retry_safe=True, retries=1)
found = lambda n: R(O.FOUND) if n else R(O.NOT_FOUND)                        # honest: never calls "not found" final
final = lambda n: R(O.FOUND) if n else R(O.NOT_FOUND, final=True)            # the app is wrong about "final"
CASES = [
    ("committed, answer lost, lookup says found",            0, 1, found, {}),
    ("committed, answer lost, found, retry allowed",         0, 1, found, RETRY),
    ("commits 1 s late, 'not found' not final",              1, 0, found, RETRY),
    ("commits 1 s late, lookup unknown",                     1, 0, lambda n: R(O.UNKNOWN), RETRY),
    ("commits 1 s late, app wrongly says 'final'",           1, 0, final, RETRY),
    ("commits 1 s late, old style False",                    1, 0, lambda n: bool(n), RETRY),
    ("commits 1 s late, old style False, no retry_safe",     1, 0, lambda n: bool(n), dict(retries=1)),
    ("no lookup at all, no retry_safe",                      1, 0, None, dict(retries=1)),
    ("caller cancels after 0.1 s, server still commits",     1, 0, found, dict(RETRY, cancel=0.1)),
]


async def main():
    print("python", sys.version.split()[0], "| agent-action-runtime 1.1.0 | 10 runs per case\n")
    for name, commit, answer, look, kw in CASES:
        res = Counter(await asyncio.gather(*(one(commit, answer, look, **kw) for _ in range(10))))
        print(f"{name:52s}", dict(res), flush=True)

try: asyncio.run(main())
finally: srv.kill()
