"""Counters per family and value.

Contract
--------
``KINDS``
    The families this index counts.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Folds one record into the counters.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Compact, order-independent encoding of the whole stored state.

Cost model
----------
Every record pays one ``index_ops`` unit per family (5).  New cells are charged
one extra unit, so a stream whose families stay within the known value pools
pays a small, sub-linear surcharge instead of a per-record tax.
"""

from __future__ import annotations

import struct

from .ingest import (FACETS, ID_FIELD, MAX_HEAD, bump)

KINDS = FACETS
TOP = MAX_HEAD
HEADER = b"MVP3"

BANDS = {
    'fileb': ('from_file', (2, 4, 6), ('fa', 'fb', 'fc', 'fd')),
    'rankb': ('to_rank', (2, 4, 6), ('ra', 'rb', 'rc', 'rd')),
}
CMP_EDGES = (2, 4, 6)
CMP_CODES = ('k0', 'k1', 'k2', 'k3')
CMP_KIND = 'spanb'

# Closed value domains: every facet value is a small, fixed code point.
DOMAIN = {
    'piece': ('pawn', 'knight', 'bishop', 'rook', 'queen', 'king'),
    'verdict': ('quiet', 'capture', 'castle', 'promotion'),
    'fileb': ('fa', 'fb', 'fc', 'fd'),
    'rankb': ('ra', 'rb', 'rc', 'rd'),
    'spanb': ('k0', 'k1', 'k2', 'k3'),
}
KIND_CODE = {kind: i for i, kind in enumerate(KINDS)}
VALUE_CODE = {kind: {value: i for i, value in enumerate(values)}
              for kind, values in DOMAIN.items()}


def cell_codes(kind, value):
    """The packed ``(kind_code, value_code)`` nibbles for one cell key."""
    return KIND_CODE[kind], VALUE_CODE[kind][value]


def cell_key(kind_code, value_code):
    """Inverse of :func:`cell_codes`."""
    kind = KINDS[kind_code]
    return kind, DOMAIN[kind][value_code]


def _band(value, edges, codes):
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = BANDS.get(kind)
    if rule is not None:
        source, edges, codes = rule
        return _band(int(record[source]), edges, codes)
    if kind == CMP_KIND:
        return _band(int(abs(record['from_file'] - record['to_rank'])),
                     CMP_EDGES, CMP_CODES)
    return record[kind]


def _offer(top, rid):
    """Keep the leading identifiers, ascending and de-duplicated."""
    if rid in top:
        return
    if len(top) < TOP:
        top.append(rid)
        top.sort()
    elif rid < top[-1]:
        top[-1] = rid
        top.sort()


def _pack_cell(kind_code, value_code, n, top_refs):
    # high nibble = kind, low nibble = value (both fit in 4 bits)
    head = bytes(((kind_code << 4) | value_code,))
    return head + struct.pack(">I", n) + bytes(top_refs)


def _unpack_cell(octet):
    return octet >> 4, octet & 0x0F


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}
        self._ids = set()

    def add(self, record, meter=None):
        bump(meter, "index_ops", len(KINDS))
        for kind in KINDS:
            value = key_of(kind, record)
            key = (kind, value)
            cell = self._stats.get(key)
            if cell is None:
                cell = [0, []]
                self._stats[key] = cell
                bump(meter, "index_ops")
            cell[0] += 1
            _offer(cell[1], record[ID_FIELD])
        self._ids.add(record[ID_FIELD])

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    def has_id(self, move_id):
        return move_id in self._ids

    def dump(self, meter=None):
        """Canonical dense encoding; identical state yields identical bytes."""
        # Global, sorted table of every identifier referenced by a top list.
        id_table = sorted({rid for (n, top) in self._stats.values()
                           for rid in top})
        id_ref = {rid: i for i, rid in enumerate(id_table)}
        parts = [HEADER]
        parts.append(bytes((len(id_table),)))
        for rid in id_table:
            raw = rid.encode("utf-8")
            parts.append(bytes((len(raw),)) + raw)
        ordered = sorted(self._stats.items())
        parts.append(bytes((len(ordered),)))
        for (kind, value), (n, top) in ordered:
            kind_code = KIND_CODE[kind]
            value_code = VALUE_CODE[kind][value]
            refs = bytes(id_ref[rid] for rid in top)
            parts.append(bytes(((kind_code << 4) | value_code, len(refs))))
            parts.append(struct.pack(">I", n))
            parts.append(refs)
        return b"".join(parts)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        pos = len(HEADER)
        id_count = data[pos]
        pos += 1
        id_table = []
        for _ in range(id_count):
            length = data[pos]
            pos += 1
            id_table.append(data[pos:pos + length].decode("utf-8"))
            pos += length
        cell_count = data[pos]
        pos += 1
        instance = cls()
        for _ in range(cell_count):
            octet = data[pos]
            ref_count = data[pos + 1]
            pos += 2
            kind_code, value_code = _unpack_cell(octet)
            (n,) = struct.unpack_from(">I", data, pos)
            pos += 4
            refs = list(data[pos:pos + ref_count])
            pos += ref_count
            kind = KINDS[kind_code]
            value = DOMAIN[kind][value_code]
            top = [id_table[ref] for ref in refs]
            instance._stats[(kind, value)] = [n, top]
            instance._ids.update(top)
        return instance
