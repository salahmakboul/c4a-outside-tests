"""One crash, then two recoveries at the same moment. Counted on the server.
Standard library only. Usage: python er004_two_recoveries.py [runs]"""
import json, os, sqlite3, subprocess, sys, tempfile, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

COMMIT_DELAY = 0.8                      # the server needs this long to commit

class Server(ThreadingHTTPServer):
    daemon_threads = True
    def __init__(self, atomic_ids):
        super().__init__(("127.0.0.1", 0), Handler)
        self.atomic_ids, self.lock = atomic_ids, threading.Lock()
        self.commits, self.running, self.seen = [], 0, set()

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def reply(self, body):
        data = json.dumps(body).encode()
        self.send_response(200); self.send_header("Content-Length", str(len(data)))
        self.end_headers(); self.wfile.write(data)
    def do_GET(self):                   # a truthful status answer
        s = self.server
        with s.lock:
            state = "committed" if s.commits else "in_progress" if s.running else "absent"
        self.reply({"state": state})
    def do_POST(self):
        s = self.server
        op = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["id"]
        with s.lock:
            if op and op in (s.seen if s.atomic_ids else set(s.commits)):
                return self.reply({"state": "duplicate"})
            s.seen.add(op); s.running += 1
        time.sleep(COMMIT_DELAY)
        with s.lock:
            s.commits.append(op); s.running -= 1
        self.reply({"state": "committed"})

def worker(role, db, url, rule, start):
    con = sqlite3.connect(db, timeout=10, isolation_level=None)
    if role == "first":                 # saves its intent, then dies before it sends
        con.execute("INSERT INTO intent VALUES ('A', 'first')")
        print("ready", flush=True); time.sleep(60)
    time.sleep(max(0, start - time.time()))
    state = json.load(urllib.request.urlopen(url))["state"]
    if state != "absent":
        return print("stop:" + state)
    if rule == "claim":                 # one atomic step decides who recovers
        if con.execute("UPDATE intent SET owner=? WHERE id='A' AND owner='first'", (role,)).rowcount != 1:
            return print("stop:not mine")
    body = json.dumps({"id": "A" if rule.startswith("same_id") else None}).encode()
    print("sent:" + json.load(urllib.request.urlopen(url, body))["state"])

def one_run(rule, offsets):
    srv = Server(atomic_ids=rule == "same_id_atomic")
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = "http://127.0.0.1:%d/" % srv.server_port
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as d:
        db = os.path.join(d, "intents.db")
        con = sqlite3.connect(db); con.execute("CREATE TABLE intent (id TEXT PRIMARY KEY, owner TEXT)")
        con.commit(); con.close()
        call = lambda role, start=0: subprocess.Popen(
            [sys.executable, __file__, "--worker", role, db, url, rule, str(start)], stdout=subprocess.PIPE, text=True)
        first = call("first"); assert first.stdout.readline().strip() == "ready"
        first.kill(); first.wait(); first.stdout.close()
        t = time.time() + 1.0
        says = [p.communicate()[0].strip() for p in [call("r%d" % i, t + o) for i, o in enumerate(offsets)]]
    srv.shutdown(); srv.server_close()
    return len(srv.commits), says

if __name__ == "__main__":
    if sys.argv[1:2] == ["--worker"]:
        worker(sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5], float(sys.argv[6])); sys.exit()
    runs = int(sys.argv[1]) if sys.argv[1:] else 10
    for name, rule, offsets in [
        ("one recovery (control), ask first", "ask", [0]),
        ("two at once, ask first", "ask", [0, 0]),
        ("two, the second 0.3 s later, ask first", "ask", [0, 0.3]),
        ("two at once, same ID, server looks it up in finished work", "same_id_late", [0, 0]),
        ("two at once, same ID, server reserves it on arrival", "same_id_atomic", [0, 0]),
        ("two at once, ask first, then one atomic claim", "claim", [0, 0])]:
        out = [one_run(rule, offsets) for _ in range(runs)]
        print("%-60s commits per run: %s" % (name, [c for c, _ in out]), "|", out[0][1], flush=True)
