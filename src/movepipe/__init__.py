"""落子合法性校验.

Records are 走子 over one move legality validation run.  A probe asks how many
records share one family value and which leading identifiers come back."""

from . import cache, index, ingest, pipeline, query, report
from .pipeline import Pipeline, run

__all__ = ["Pipeline", "run", "cache", "index", "ingest", "pipeline", "query", "report"]
