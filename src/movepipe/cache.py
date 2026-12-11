"""Bounded LRU store in front of the counters.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Store of per-key counters bound to one index.  Capacity ``0`` switches the
    store off (nothing is kept, nothing is returned); capacity ``1`` keeps only
    the most recently written entry.
``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The stored counters, or ``None`` when the entry is absent.
``store(kind, value, stat, meter=None) -> None``
    Stores ``stat`` under the composite key ``(kind, value)``.
``peek(kind, value) -> dict | None``
    Reads without touching counters, metrics or recency.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries, in a stable canonical order.
``dump() -> bytes``
    Order-independent encoding of :meth:`entries`.
"""

from __future__ import annotations

import struct

from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 30
HEADER = b"MVC3"


class Cache:
    """Front store of per-key counters with LRU eviction."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def lookup(self, kind, value, meter=None):
        if self._capacity == 0:
            bump(meter, "query_ops")
            bump(meter, "cache_misses")
            return None
        slot = self._items.get((kind, value))
        if slot is None:
            bump(meter, "query_ops")
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end((kind, value))
        bump(meter, "query_ops")
        bump(meter, "cache_hits")
        return {"n": slot["n"], "top": list(slot["top"])}

    def store(self, kind, value, stat, meter=None):
        if self._capacity == 0:
            return
        key = (kind, value)
        payload = {"n": int(stat["n"]), "top": list(stat["top"])}
        if key in self._items:
            self._items[key] = payload
            self._items.move_to_end(key)
        else:
            self._items[key] = payload
            while len(self._items) > self._capacity:
                self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        if slot is None:
            return None
        return {"n": slot["n"], "top": list(slot["top"])}

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(kind, value, slot["n"], list(slot["top"]))
                for (kind, value), slot in sorted(self._items.items())]

    def dump(self, meter=None):
        # Local sorted string table so repeated identifiers are stored once.
        id_table = sorted({rid for slot in self._items.values()
                           for rid in slot["top"]})
        id_ref = {rid: i for i, rid in enumerate(id_table)}
        parts = [HEADER]
        parts.append(bytes((len(id_table),)))
        for rid in id_table:
            raw = rid.encode("utf-8")
            parts.append(bytes((len(raw),)) + raw)
        parts.append(bytes((len(self._items),)))
        for (kind, value), slot in sorted(self._items.items()):
            raw_kind = kind.encode("utf-8")
            raw_value = value.encode("utf-8")
            parts.append(bytes((len(raw_kind),)) + raw_kind)
            parts.append(bytes((len(raw_value),)) + raw_value)
            parts.append(struct.pack(">I", slot["n"]))
            top = slot["top"]
            parts.append(bytes((len(top),)))
            parts.append(bytes(id_ref[rid] for rid in top))
        return b"".join(parts)

    @classmethod
    def load(cls, data, index):
        if not data.startswith(HEADER):
            raise ValueError("bad cache header")
        pos = len(HEADER)
        id_count = data[pos]
        pos += 1
        id_table = []
        for _ in range(id_count):
            length = data[pos]
            pos += 1
            id_table.append(data[pos:pos + length].decode("utf-8"))
            pos += length
        entry_count = data[pos]
        pos += 1
        instance = cls(index)
        for _ in range(entry_count):
            kl = data[pos]
            pos += 1
            kind = data[pos:pos + kl].decode("utf-8")
            pos += kl
            vl = data[pos]
            pos += 1
            value = data[pos:pos + vl].decode("utf-8")
            pos += vl
            (n,) = struct.unpack_from(">I", data, pos)
            pos += 4
            top_count = data[pos]
            pos += 1
            refs = list(data[pos:pos + top_count])
            pos += top_count
            instance._items[(kind, value)] = {
                "n": n, "top": [id_table[r] for r in refs]}
        return instance
