import json, sys
inp, runs, sc = ["examples/langgraph"], 120, ["refund", "refund_pair", "refund_lookup"]
def row(name, env, scenarios=None):
    r = {"name": name, "inputs": inp, "python": "examples/langgraph/requirements.txt",
         "cmd": ["env", *env, "{python}", "examples/langgraph/harness.py"]}
    if scenarios: r["scenarios"] = scenarios
    return r
rows = []
for d in ("async", "sync"):
    dur = f"LG_DURABILITY={d}"
    rows += [row(f"LangGraph {d}", [dur]), row(f"LangGraph {d} + key", ["LG_KEY=1", dur]),
             row(f"LangGraph {d} + call4agents", ["LG_C4A=doubt", dur]),
             row(f"LangGraph {d} + call4agents + service key", ["LG_C4A=key", dur]),
             row(f"LangGraph {d} + call4agents + lookup", ["LG_C4A=lookup", dur], ["refund_lookup"])]
json.dump({"root": "..", "runs": runs, "scenarios": sc, "harnesses": rows}, open(sys.argv[1], "w"), indent=1)
