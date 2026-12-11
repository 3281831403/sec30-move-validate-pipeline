"""Intake for the 落子合法性校验 pipeline.

Contract
--------
``SCHEMA``
    Record fields, in order: (`move`, `piece`, `verdict`, `from_file`, `to_rank`, `ply`).
``FACETS``
    The queryable families: (`piece`, `verdict`, `fileb`, `rankb`, `spanb`).
``normalize_record(raw, meter=None) -> dict``
    Strictly validated record with canonical textual fields.
``normalize_request(raw, meter=None) -> dict``
    Strictly validated probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the accepted items and the refusals, keeping every
    refusal reason.

Cost model
----------
One ``ingest_ops`` unit per field that is read; one extra unit when a textual
field needs canonicalisation (strip/lower).  Rejected rows only pay for the
fields inspected up to the point of refusal.
"""

from __future__ import annotations

SCHEMA = ('move', 'piece', 'verdict', 'from_file', 'to_rank', 'ply')
FACETS = ('piece', 'verdict', 'fileb', 'rankb', 'spanb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'move'
WORD_FIELD = 'piece'
CODE_FIELD = 'verdict'
WORDS = ('piece', 'verdict')
NUMBERS = ('from_file', 'to_rank', 'ply')

PIECES = ('pawn', 'knight', 'bishop', 'rook', 'queen', 'king')
VERDICTS = ('quiet', 'capture', 'castle', 'promotion')
RANGES = {
    'from_file': (0, 7),
    'to_rank': (0, 7),
    'ply': (1, 80),
}

# Closed value domain per queryable family; a probe key outside it is refused.
_DOMAIN_VALUES = {
    'piece': PIECES,
    'verdict': VERDICTS,
    'fileb': ('fa', 'fb', 'fc', 'fd'),
    'rankb': ('ra', 'rb', 'rc', 'rd'),
    'spanb': ('k0', 'k1', 'k2', 'k3'),
}


class Rejected(ValueError):
    """Raised when a raw 走子 or probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _clean_text(value):
    """Canonical text plus a flag saying whether work was needed."""
    cleaned = value.strip().lower()
    return cleaned, cleaned != value


def normalize_record(raw, meter=None, seen_ids=None):
    """Validate and canonicalise one raw record.

    Raises :class:`Rejected` with a stable, countable reason on any failure.
    """
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if name == ID_FIELD:
            if not isinstance(value, str):
                raise Rejected("bad:" + name)
            cleaned, changed = _clean_text(value)
            if changed:
                bump(meter, "ingest_ops")
            if not cleaned or len(cleaned) > MAX_ID:
                raise Rejected("range:" + name)
            if any(ch.isspace() for ch in cleaned):
                raise Rejected("bad:" + name)
            if seen_ids is not None and cleaned in seen_ids:
                raise Rejected("duplicate:" + name)
            out[name] = cleaned
            continue
        if name in WORDS:
            if not isinstance(value, str):
                raise Rejected("bad:" + name)
            cleaned, changed = _clean_text(value)
            if changed:
                bump(meter, "ingest_ops")
            if not cleaned:
                raise Rejected("bad:" + name)
            allowed = PIECES if name == WORD_FIELD else VERDICTS
            if cleaned not in allowed:
                raise Rejected("value:" + name)
            out[name] = cleaned
            continue
        # numeric fields: strict ints (bool rejected), range checked
        if isinstance(value, bool) or not isinstance(value, int):
            raise Rejected("bad:" + name)
        low, high = RANGES[name]
        if not low <= value <= high:
            raise Rejected("range:" + name)
        out[name] = value
    if seen_ids is not None:
        seen_ids.add(out[ID_FIELD])
    return out


def normalize_request(raw, meter=None):
    """Validate and canonicalise one raw probe."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("rid", "facet", "key", "want"):
        if name not in raw:
            raise Rejected("missing:" + name)
    rid = raw["rid"]
    facet = raw["facet"]
    key = raw["key"]
    want = raw["want"]
    if not isinstance(rid, str) or not rid.strip():
        raise Rejected("bad:rid")
    if not isinstance(facet, str):
        raise Rejected("bad:facet")
    facet_clean = facet.strip().lower()
    if facet_clean not in FACETS:
        raise Rejected("value:facet")
    if not isinstance(key, str):
        raise Rejected("bad:key")
    key_clean = key.strip().lower()
    if not key_clean:
        raise Rejected("bad:key")
    if key_clean not in _DOMAIN_VALUES[facet_clean]:
        raise Rejected("value:key")
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("bad:want")
    if not 1 <= want <= MAX_HEAD:
        raise Rejected("range:want")
    return {
        "rid": rid.strip(),
        "facet": facet_clean,
        "key": key_clean,
        "want": want,
    }


def ingest_batch(rows, meter=None, seen_ids=None):
    """Read a batch of records, splitting accepted rows from refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter, seen_ids))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, splitting valid probes from refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
