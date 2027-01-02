Runs two public test projects against call4agents 0.13.0 from PyPI, on a GitHub machine with no secrets and no permissions.
- Ravjot03/guard-bench at 021cf67 (MIT)
- MrKuros/harness-tester at 4d06a61 (Apache-2.0)

`er004/`: two fixtures for [agent-ready-engineering ER-004](https://github.com/tubban1/agent-ready-engineering/issues/85), standard library only, no Call4Agents code.
`python er004/claims.py 10 raw.jsonl` takes about 80 seconds and writes one line per run.
