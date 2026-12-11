"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

Contract
--------
``Pipeline()``
    Empty model.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Folds one batch into the model, refusing every unreadable row.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per *valid* probe, in input order; invalid probes are
    refused and never affect the other answers.
``Pipeline.snapshot() -> bytes``
    One canonical byte string for the whole model state, independent of the
    order rows and probes arrived in.
``Pipeline.metrics() -> dict``
    Counter mapping.
``Pipeline.report(truth=None) -> dict``
    The 18-field summary over the last answers.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

import hashlib
import struct

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"MVD3"


def _short(text):
    raw = text.encode("utf-8")
    return bytes((len(raw),)) + raw


def _encode_id(move_id):
    """Compact identifier: prefix letters + a numeric suffix, else a string."""
    split = len(move_id)
    while split > 0 and move_id[split - 1].isdigit():
        split -= 1
    prefix, number_text = move_id[:split], move_id[split:]
    if prefix and prefix.isalpha() and number_text:
        number = int(number_text)
        if number <= 0xFFFF:
            width, code = 2, 1
        elif number <= 0xFFFFFFFF:
            width, code = 4, 2
        else:
            width, code = 8, 3
        raw_prefix = prefix.encode("ascii")
        if len(raw_prefix) <= 0x1F:
            tag = 0x80 | (code << 5) | len(raw_prefix)
            return (bytes((tag,)) + raw_prefix
                    + number.to_bytes(width, "big"))
    return _short(move_id)


def _decode_id(buf, pos):
    tag = buf[pos]
    pos += 1
    if tag & 0x80:
        width = 1 << ((tag >> 5) & 0x03)
        prefix_len = tag & 0x1F
        prefix = buf[pos:pos + prefix_len].decode("ascii")
        pos += prefix_len
        number = int.from_bytes(buf[pos:pos + width], "big")
        return prefix + str(number), pos + width
    return buf[pos:pos + tag].decode("utf-8"), pos + tag


class Pipeline:
    """Model state for one validation run."""

    def __init__(self, cache_capacity=cache_module.DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity=cache_capacity)
        self._meter = {}
        self._answers = []
        self._reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        seen_ids = set(self._index._ids)
        batch = ingest.ingest_batch(rows, self._meter, seen_ids)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        # New data invalidates every cached counter.
        if batch["accepted"]:
            self._cache.clear()
        for refusal in batch["rejected"]:
            reason = refusal["reason"]
            self._reasons[reason] = self._reasons.get(reason, 0) + 1
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted_rows", len(batch["accepted"]))
        ingest.bump(self._meter, "rejected_rows", len(batch["rejected"]))
        self._meter["reasons"] = dict(self._reasons)
        self._meter["cells"] = self._index.entries()
        return {"accepted": len(batch["accepted"]),
                "rejected": len(batch["rejected"])}

    def query(self, requests):
        requests = list(requests)
        result = query_module.answer_all(
            self._index, self._cache, requests, self._meter)
        self._answers = result["answers"]
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "answered", len(self._answers))
        ingest.bump(self._meter, "refused_requests", len(result["rejected"]))
        self._meter["cells"] = self._index.entries()
        return self._answers

    def metrics(self):
        snapshot = dict(self._meter)
        snapshot["reasons"] = dict(self._reasons)
        return snapshot

    def _encode_index(self, id_ref):
        """Canonical index cells over the shared identifier table."""
        parts = []
        ordered = sorted(self._index._stats.items())
        parts.append(bytes((len(ordered),)))
        for (kind, value), (n, top) in ordered:
            kind_code, value_code = index_module.cell_codes(kind, value)
            refs = bytes(id_ref[rid] for rid in top)
            parts.append(bytes(((kind_code << 4) | value_code, len(refs))))
            parts.append(struct.pack(">I", n))
            parts.append(refs)
        return b"".join(parts)

    def _encode_cache(self, id_ref):
        """Canonical cache cells over the same shared identifier table."""
        parts = [bytes((len(self._cache._items),))]
        for (kind, value), slot in sorted(self._cache._items.items()):
            kind_code, value_code = index_module.cell_codes(kind, value)
            refs = bytes(id_ref[rid] for rid in slot["top"])
            parts.append(bytes(((kind_code << 4) | value_code, len(refs))))
            parts.append(struct.pack(">I", slot["n"]))
            parts.append(refs)
        return b"".join(parts)

    def _encoded(self):
        # One shared, sorted identifier table for index and cache alike.
        id_table = sorted(
            {rid for (n, top) in self._index._stats.values() for rid in top}
            | {rid for slot in self._cache._items.values()
               for rid in slot["top"]})
        id_ref = {rid: i for i, rid in enumerate(id_table)}
        table = bytes((len(id_table),)) + b"".join(
            _encode_id(rid) for rid in id_table)
        index_blob = self._encode_index(id_ref)
        cache_blob = self._encode_cache(id_ref)
        digest = hashlib.sha256(index_blob).hexdigest()
        body = table + index_blob + cache_blob
        return HEADER + struct.pack(">I", len(body)) + body, digest

    def snapshot(self):
        blob, _digest = self._encoded()
        return blob

    def report(self, truth=None):
        blob, digest = self._encoded()
        state = {"digest": digest, "bytes": len(blob)}
        return report_module.build(self._answers, truth, self.metrics(), state)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {"answers": answers, "report": summary,
            "snapshot": snapshot, "bytes": len(snapshot)}
