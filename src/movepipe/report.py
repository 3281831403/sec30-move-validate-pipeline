"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The 18 names every summary carries, in a fixed order.
``build(answers, truth=None, metrics=None, state=None) -> dict``
    Build the operational summary for one answer pass.

The summary is order-independent: shuffling the probes never changes a value.
"""

from __future__ import annotations

FIELDS = ('seen', 'valid', 'invalid', 'invalid_by_reason', 'checks', 'answered',
          'refused', 'matched', 'match_share', 'intake_cost', 'index_cost',
          'probe_cost', 'reads', 'warm', 'cold', 'cells', 'digest', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def build(answers, truth=None, metrics=None, state=None):
    """Build the 18-field operational summary."""
    metrics = metrics or {}
    state = state or {}
    truth = truth or {}

    matched = 0
    if truth:
        for answer in answers:
            wanted = truth.get(answer.get("rid"))
            if wanted is None:
                continue
            if (int(answer["total"]) == int(wanted[0])
                    and list(answer["head"]) == list(wanted[1])):
                matched += 1
        share = float(matched) / len(truth) if truth else 0.0
    else:
        share = 0.0

    seen = int(metrics.get("rows_seen", 0))
    rejected_rows = int(metrics.get("rejected_rows", 0))
    reason_counts = dict(metrics.get("reasons", {}))
    probes_seen = int(metrics.get("requests_seen", 0))
    refused_probes = int(metrics.get("refused_requests", 0))
    digest = state.get("digest", "")
    stored = state.get("bytes", 0)

    summary = {
        SEEN: seen,
        KEPT: seen - rejected_rows,
        DISCARDED: rejected_rows,
        REASONS: reason_counts,
        PROBES: probes_seen,
        ANSWERED: len(answers),
        REFUSED: refused_probes,
        MATCHED: matched,
        SHARE: round(share, 4),
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(metrics.get("cells", 0)),
        DIGEST: digest,
        BYTES: int(stored),
    }
    return summary
