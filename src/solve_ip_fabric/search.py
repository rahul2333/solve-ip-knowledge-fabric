from __future__ import annotations

import math
import re
from typing import Any

from .storage import Catalog


TOKEN = re.compile(r"[a-z0-9]{2,}")


def _tokens(text: str) -> set[str]:
    return set(TOKEN.findall(text.lower()))


def _similarity(query: set[str], text: str) -> float:
    candidate = _tokens(text)
    if not query or not candidate:
        return 0.0
    return len(query & candidate) / math.sqrt(len(query) * len(candidate))


def hybrid_search(catalog: Catalog, query: str, limit: int = 10, source: str | None = None) -> list[dict[str, Any]]:
    """Blend FTS relevance with a deterministic lexical-vector proxy.

    The vector proxy keeps the demo dependency-free. In production, replace it with
    pgvector/OpenSearch ANN retrieval while retaining the result fusion contract.
    """
    limit = max(1, min(limit, 100))
    try:
        lexical = catalog.search_lexical(query, min(limit * 4, 100), source)
    except Exception:
        lexical = []
    lexical_rank = {row["id"]: rank for rank, row in enumerate(lexical, start=1)}
    q_tokens = _tokens(query)
    vector_rows = [row for row in catalog.all_documents(source)]
    vector_ranked = sorted(
        ((row, _similarity(q_tokens, row["title"] + " " + row["body"])) for row in vector_rows),
        key=lambda item: item[1], reverse=True,
    )
    vector_ranked = [row for row, score in vector_ranked if score > 0]
    vector_rank = {row["id"]: rank for rank, row in enumerate(vector_ranked[:limit * 4], start=1)}
    by_id = {row["id"]: row for row in lexical + vector_ranked[:limit * 4]}
    fused = []
    for doc_id, row in by_id.items():
        rrf = (1 / (60 + lexical_rank[doc_id]) if doc_id in lexical_rank else 0) + (1 / (60 + vector_rank[doc_id]) if doc_id in vector_rank else 0)
        fused.append((rrf, row))
    fused.sort(key=lambda item: item[0], reverse=True)
    return [{"score": round(score, 6), "document": row} for score, row in fused[:limit]]
