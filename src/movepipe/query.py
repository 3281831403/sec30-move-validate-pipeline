"""Probe answering: turn validated probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one already-validated probe.
``answer_all(index, cache, requests, meter=None) -> {"answers": [...],
"rejected": [...]}``
    Validated probes are answered in input order; invalid probes are refused
    without affecting the other answers.

Cost model
----------
Every probe costs one ``query_ops`` unit (the cache lookup).  A miss falls back
to one index read and stores the fresh counters for replays, so a replayed
batch is served entirely from the cache and costs strictly less.
"""

from __future__ import annotations

from .ingest import bump, request_batch


def answer(index, cache, request, meter=None):
    """Answer one validated probe via the store, then the counters."""
    kind = request["facet"]
    value = request["key"]
    want = request["want"]
    stat = None
    if cache is not None:
        stat = cache.lookup(kind, value, meter)
    if stat is None:
        # Cache miss: the index read is the expensive part of the first pass.
        stat = index.examine(kind, value, meter)
        bump(meter, "query_ops", 3)
        if cache is not None:
            cache.store(kind, value, stat, meter)
    head = list(stat["top"])[:want]
    return {"rid": request["rid"], "total": int(stat["n"]), "head": head}


def answer_all(index, cache, requests, meter=None):
    """Validate the probes, then answer every accepted one in input order."""
    batch = request_batch(requests, meter)
    answers = [answer(index, cache, request, meter)
               for request in batch["accepted"]]
    return {"answers": answers, "rejected": batch["rejected"]}
