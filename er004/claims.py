"""ER-004, second part: what happens to the worker that holds the claim? Effects are counted on the server.
Standard library only. Usage: python er004_claims.py [runs] [raw.jsonl]"""
import json, os, sqlite3, subprocess, sys, tempfile, threading, time, urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

COMMIT, LEASE = 0.3, 1.0                # seconds: the server's commit time, the life of a claim

class Server(ThreadingHTTPServer):
    daemon_threads = True
    def handle_error(self, *a): pass     # a killed worker leaves a broken connection
    def __init__(self, rules):
        super().__init__(("127.0.0.1", 0), Handler)
        self.rules, self.lock = rules, threading.Lock()
        self.commits, self.running, self.seen, self.newest = [], [], {}, {}

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def reply(self, state):
        data = json.dumps({"state": state}).encode()
        self.send_response(200); self.send_header("Content-Length", str(len(data))); self.end_headers(); self.wfile.write(data)
    def do_GET(self):                   # truthful, about one operation or (rule "one status") about the whole server
        s, op = self.server, self.path.strip("/")
        mine = lambda ops: bool(ops) if "one status" in s.rules else op in ops
        with s.lock:
            state = "committed" if mine([c["id"] for c in s.commits]) else "in_progress" if mine(s.running) else "absent"
        self.reply(state)
    def do_POST(self):
        s, m = self.server, json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with s.lock:
            if "fence" in s.rules:      # refuse a claim number older than the newest one seen
                if m["claim"] < s.newest.get(m["id"], 0): return self.reply("old claim refused")
                s.newest[m["id"]] = m["claim"]
            if "reserve" in s.rules and m["id"] in s.seen:
                same = s.seen[m["id"]] == m["amount"]
                return self.reply("duplicate" if same or "compare" not in s.rules else "conflict")
            s.seen[m["id"]] = m["amount"]; s.running.append(m["id"])
        time.sleep(COMMIT)
        with s.lock:
            s.running.remove(m["id"]); s.commits.append(m)
        self.reply("committed")

def worker(name, db, url, o):
    """look at the status, take the claim, maybe check it again, maybe stop for a while, send"""
    con = sqlite3.connect(db, timeout=10, isolation_level=None)
    ask = lambda: json.load(urllib.request.urlopen(url + o.get("op", "A")))["state"]
    if (state := ask()) != "absent": return print("stop: " + state)
    now = time.time(); until = now + LEASE if o.get("expiry") else 9e12
    if con.execute("UPDATE intent SET owner=?, claim=claim+1, until=? WHERE id='A' AND (owner='first' OR until<?)", (name, until, now)).rowcount != 1:
        return print("stop: claimed by another worker")
    claim = con.execute("SELECT claim FROM intent WHERE id='A'").fetchone()[0]
    print("claimed", flush=True)
    if o.get("pause_at") == "before check": time.sleep(o["pause"])
    if o.get("check") and con.execute("SELECT claim FROM intent WHERE id='A'").fetchone()[0] != claim:
        return print("stop: lost the claim")
    if o.get("pause_at") == "before send": time.sleep(o["pause"])
    body = json.dumps({"id": "A", "amount": o.get("amount", 10), "claim": claim}).encode()
    print("sent: " + json.load(urllib.request.urlopen(url, body))["state"])

def one_run(case):
    srv = Server(case.get("server", []))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = "http://127.0.0.1:%d/" % srv.server_port
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as d:
        db = os.path.join(d, "intents.db"); con = sqlite3.connect(db, isolation_level=None)
        # the first worker saved its intent and died before it sent anything
        con.execute("CREATE TABLE intent (id TEXT PRIMARY KEY, owner TEXT, claim INT, until REAL)")
        con.execute("INSERT INTO intent VALUES ('A', 'first', 0, 0)")
        for m in case.get("already", []): srv.commits.append(m); srv.seen[m["id"]] = m["amount"]
        procs, says = [], []
        for i, w in enumerate(case["workers"]):
            time.sleep(w.get("wait", 0))
            p = subprocess.Popen([sys.executable, os.path.abspath(__file__), "--worker", "r%d" % (i + 1), db, url, json.dumps(w)], stdout=subprocess.PIPE, text=True)
            line = p.stdout.readline().strip()
            if w.get("kill"): time.sleep(w["kill"]); p.kill(); line += ", killed"
            procs.append(p); says.append(line)
        for i, p in enumerate(procs):
            rest = p.communicate()[0].strip(); says[i] += (", " + rest) if rest else ""
        time.sleep(COMMIT + 0.1); con.close()
    srv.shutdown(); srv.server_close()
    mine = [c for c in srv.commits if c["id"] == "A"]
    return {"commits": len(mine), "amounts": [c["amount"] for c in mine], "claims": [c.get("claim") for c in mine], "workers": says}

E = {"expiry": True}
KILLED = {"kill": 0.01, "pause_at": "before send", "pause": 9}
STALE = {**E, "pause_at": "before send", "pause": 2.5}                                       # wakes up after r2 has finished
NEXT = {**E, "wait": 1.3}
CASES = [
 ("claim without expiry, its holder dies before sending", 1, {"workers": [KILLED, {"wait": 1.3}]}),
 ("claim with expiry, its holder dies before sending", 1, {"workers": [{**E, **KILLED}, NEXT]}),
 ("claim with expiry, its holder dies after sending", 1, {"workers": [{**E, "kill": 0.15}, NEXT]}),
 ("claim with expiry, its holder is only slow and sends after the next one", 1, {"workers": [STALE, NEXT]}),
 ("  + the holder checks its claim again after the pause", 1, {"workers": [{**STALE, "check": True, "pause_at": "before check"}, NEXT]}),
 ("  + the holder checks its claim again, and the pause comes after the check", 1, {"workers": [{**STALE, "check": True}, NEXT]}),
 ("  + the server refuses an older claim number", 1, {"server": ["fence"], "workers": [STALE, NEXT]}),
 ("  + the server refuses an older claim number, but the old holder sends first", 1, {"server": ["fence"], "workers": [{**STALE, "pause": 2.0}, {**NEXT, "pause_at": "before send", "pause": 2.0}]}),
 ("  + the same, and the server reserves the operation ID on arrival", 1, {"server": ["fence", "reserve"], "workers": [{**STALE, "pause": 2.0}, {**NEXT, "pause_at": "before send", "pause": 2.0}]}),
 ("another operation B is done; status is about the whole server", 1, {"server": ["one status"], "already": [{"id": "B", "amount": 7}], "workers": [{}]}),
 ("another operation B is done; status is about operation A", 1, {"already": [{"id": "B", "amount": 7}], "workers": [{}]}),
 ("same ID, other amount; the server compares only the ID", 1, {"server": ["reserve"], "workers": [{**STALE, "pause": 2.5}, {**NEXT, "amount": 20}]}),
 ("same ID, other amount; the server compares ID and amount", 1, {"server": ["reserve", "compare"], "workers": [{**STALE, "pause": 2.5}, {**NEXT, "amount": 20}]})]

if __name__ == "__main__":
    if sys.argv[1:2] == ["--worker"]:
        worker(sys.argv[2], sys.argv[3], sys.argv[4], json.loads(sys.argv[5])); sys.exit()
    runs = int(sys.argv[1]) if sys.argv[1:] else 10
    raw = open(sys.argv[2], "w", encoding="utf-8") if sys.argv[2:] else None
    with ThreadPoolExecutor(8) as pool:
        for name, want, case in CASES:
            out = list(pool.map(lambda _: one_run(case), range(runs)))
            print("%-80s %s | %s" % (name, " ".join(str(r["commits"]) for r in out), out[0]["workers"]), flush=True)
            if raw: [raw.write(json.dumps({"case": name.strip(" +"), "run": i, **r}) + "\n") for i, r in enumerate(out)]
