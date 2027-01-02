"""aip#63: two resumes at once, and a resume that is killed inside the step. Counts lines written by the step's script.
Usage: trial.py <aip command> <label>"""
import json, os, pathlib, signal, subprocess, sys, tempfile, time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
AIP, LABEL = sys.argv[1:3]
PROC = '''Procedure pay_once
  "Ask once, then pay."

  Requires python 3.10

Start "A label." {
  label: string
  Next_Step ask
}

Task_Agent ask "Answer." {
  Read label
  Produce reply: string
  Next_Step pay
}

Execute pay "Write one line." {
  Read reply
  Run_Script scripts/pay.py
  Produce ok: string
  Next_Step end
}

End "Paid." {
  Read ok
}
'''
PAY = '''import json, os, sys, time
d = json.load(sys.stdin)
open(os.environ["LOG"], "a").write(d["state"]["reply"] + "\\n")
time.sleep(float(os.environ.get("AFTER", "0.2")))
json.dump({"ok": "yes"}, sys.stdout)
'''
def start(d):
    f = pathlib.Path(d, "pay_once"); (f / "scripts").mkdir(parents=True)
    (f / "procedure.aip").write_text(PROC); (f / "scripts/pay.py").write_text(PAY)
    env = {**os.environ, "AIP_HOME": str(pathlib.Path(d, "home")), "LOG": str(pathlib.Path(d, "log"))}
    p = subprocess.run([AIP, "run", str(f), "--inputs", '{"label":"x"}'], env=env, cwd=d, capture_output=True, text=True)
    try: return env, json.loads(p.stdout)["run_id"]
    except Exception: sys.exit("cannot start: " + p.stdout + p.stderr)
def resume(env, rid, reply, **more):
    return subprocess.Popen([AIP, "resume", rid, "--answers", json.dumps({"reply": reply})], env={**env, **more}, cwd=os.path.dirname(env["LOG"]),
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
def lines(env): return len(open(env["LOG"]).read().split()) if os.path.exists(env["LOG"]) else 0
def together(_):
    with tempfile.TemporaryDirectory() as d:
        env, rid = start(d); ps = [resume(env, rid, r) for r in "AB"]; [p.communicate() for p in ps]
        return "script ran %d, exit 0: %d" % (lines(env), sum(p.returncode == 0 for p in ps))
def killed(_):
    with tempfile.TemporaryDirectory() as d:
        env, rid = start(d); p = resume(env, rid, "A", AFTER="5"); t = time.time()
        while not lines(env) and time.time() - t < 20: time.sleep(0.02)
        os.killpg(p.pid, signal.SIGKILL); p.communicate()
        q = resume(env, rid, "A"); out = q.communicate()[0]
        return "script ran %d, second exit %s %s" % (lines(env), q.returncode, "" if q.returncode == 0 else out.strip()[:160])
def refused(_):
    """a wrong answer is refused, and a right one still works after it"""
    with tempfile.TemporaryDirectory() as d:
        env, rid = start(d)
        bad = subprocess.run([AIP, "resume", rid, "--answers", '{"other":"A"}'], env=env, cwd=d, capture_output=True, text=True)
        good = resume(env, rid, "A"); good.communicate()
        return "wrong answer exit %d, then right answer exit %d, script ran %d" % (bad.returncode, good.returncode, lines(env))
with ThreadPoolExecutor(2) as pool:
    for f, n in ((together, 30), (killed, 10), (refused, 5)):
        print(LABEL, "|", f.__name__, "|", dict(Counter(pool.map(f, range(n)))), flush=True)
