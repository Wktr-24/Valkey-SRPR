"""Experiments on the local environment: runs, analysis of their results and the result report.

One run = one directory results/<run_id>/ with the decision logs of the instances (decisions/),
the k6 summary and per-request log (client/), the fault events (events.jsonl), cluster snapshots
(cluster/), the parameters (run.json) and the computed metrics (analysis.json).
Command line: ``python -m srpr.experiments``.
"""
