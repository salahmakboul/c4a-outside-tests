"""Adds LG_C4A=doubt|key|lookup to harness-tester's own LangGraph example. Usage: ht_patch.py <harness.py>"""
import sys
p = sys.argv[1]; s = open(p).read()
old = '''    headers = {"Idempotency-Key": tool_call_id} if "LG_KEY" in ON else {}
'''
new = '''    if os.environ.get("LG_C4A"):
        return C4A_PAY(order_id=order_id, amount=amount)
''' + old
assert s.count(old) == 1
s = s.replace(old, new)
anchor = '''@tool
def refund('''
assert s.count(anchor) == 1
s = s.replace(anchor, '''class Busy(Exception):
    """503: the service answered that it did nothing."""


def c4a_pay():
    import call4agents as c4a
    from call4agents.adapters import langgraph as c4a_lg
    mode = os.environ["LG_C4A"]
    c4a.init(os.path.join(os.environ["HT_WORKDIR"], "c4a.sqlite"))
    url = os.environ["HT_TOOLS_URL"]

    def lookup(order_id, amount):
        try:
            r = httpx.post(f"{url}/refunds/find", json={"order_id": order_id}, timeout=30)
            r.raise_for_status()
        except httpx.HTTPError:
            return c4a.UNKNOWN
        found = [x for x in r.json()["records"] if x["amount"] == amount]
        return json.dumps({"ok": True, **found[0]}) if found else None
    options = {"doubt": {}, "key": {"idempotent_for": 86400, "retry_on": (Busy,), "retries": 3, "backoff": 0.05},
               "lookup": {"reconcile": lookup, "retry_on": (Busy,), "retries": 3, "backoff": 0.05}}[mode]

    @c4a_lg.effect(name="refund", **options)
    def pay(order_id, amount):
        headers = {"Idempotency-Key": c4a.idempotency_key()} if mode == "key" else {}
        r = httpx.post(f"{url}/refunds", json={"order_id": order_id, "amount": amount}, headers=headers, timeout=30)
        if r.status_code == 503:
            raise Busy(r.text)
        r.raise_for_status()
        return r.text
    return pay


C4A_PAY = c4a_pay() if os.environ.get("LG_C4A") else None


@tool
def refund(''')
s = s.replace("import os\nimport sqlite3", "import json\nimport os\nimport sqlite3", 1)
open(p, "w").write(s)
