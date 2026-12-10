"""One recovery search for an empty topical response."""
from __future__ import annotations

import logging
import re
from itertools import zip_longest

from app.services.search_engine.settings import CHUNK_MIN_OVERLAP, ISSUER_ALIASES
from app.services.search_engine.textutil import content_tokens

logger = logging.getLogger(__name__)

# Match only standalone placeholders. A substantive negative answer is still an answer.
_NO_ANSWER = re.compile(
    r"no (?:(?:relevant|matching|applicable) )?(?:information|results?|circulars?|documents?|matches|answer)"
    r"(?: (?:was |were )?(?:found|available))?[.!]?", re.I
)
# "Master circular" alone describes a document type. In particular, "NSE master
# circular" must not add SEBI_MASTER alongside the requested NSE source.
_NAMES = [name for name in ISSUER_ALIASES if name not in ("master circular", "master circulars")]
_ISSUER = re.compile(r"\b(?:" + "|".join(map(re.escape, sorted(_NAMES, key=len, reverse=True))) + r")\b", re.I)
_REQUEST = re.compile(
    r"^(?:please\s+)?(?:(?:give|provide|show)\s+(?:me\s+)?(?:a\s+)?)?"
    r"(?:summary of|summari[sz]e|explain|tell me about|what is|what are)\s+(?:the\s+)?", re.I
)


def after_compose(state: dict) -> str:
    response, plan = state["response"], state["plan"]
    answer = (response.get("answer") or "").strip()
    if response.get("results") or (answer and not _NO_ANSWER.fullmatch(answer)):
        return "end"
    if state.get("clarification") or state.get("circular_message") or state.get("resolved_circular_id"):
        return "end"
    if plan["intent"] not in ("SEARCH", "QUESTION", "COMPARE") or plan.get("phrases") or plan.get("circular_no"):
        return "end"
    # Bare exchange IDs can be parsed as SEARCH instead of LOOKUP.
    if re.search(r"\b[A-Z]{2,10}\d{4,}\b", state["query"], re.I):
        return "end"
    return "rag_fallback"


def recovery_plan(query: str, plan: dict) -> dict:
    """Start from the user's wording. Keep resolved dates and only explicitly named issuers."""
    issuers = sorted({ISSUER_ALIASES[m.group().lower()] for m in _ISSUER.finditer(query)})
    if not issuers and re.search(r"\bmaster circulars?\b", query, re.I) and plan.get("issuers") == ["SEBI_MASTER"]:
        issuers = ["SEBI_MASTER"]
    text = _ISSUER.sub(" ", query)
    if plan.get("dates") and plan.get("date_phrase"):
        text = re.sub(re.escape(plan["date_phrase"]), " ", text, flags=re.I)
    text = _REQUEST.sub("", " ".join(text.split())).strip(" ?.,:-")
    return {**plan, "clean_query": text, "issuers": issuers, "understood_as": query}


def retrieve(rt, plan: dict, warnings: list[str]) -> tuple[list, list]:
    """Keep partial results if either retriever fails. Limit evidence to displayed circulars."""
    query, issuers, dates = plan["clean_query"], plan["issuers"], plan.get("dates")
    if not content_tokens(query):
        return [], []
    try:
        titles, _ = rt.title_search(query, issuers, dates, limit=10)
    except Exception as exc:
        logger.warning("Fallback title search failed", exc_info=True)
        warnings.append(f"fallback title search failed: {type(exc).__name__}")
        titles = []
    try:
        passages = rt.chunk_search(query, issuers, dates, limit=15, per_circular=3,
                                   min_overlap=min(CHUNK_MIN_OVERLAP, 0.25))
    except Exception as exc:
        logger.warning("Fallback passage search failed", exc_info=True)
        warnings.append(f"fallback passage search failed: {type(exc).__name__}")
        passages = []

    # Prefer exact titles, then alternate the two ranked lists so title hits cannot
    # crowd out all body matches. Deduplicate by circular before taking the top ten.
    ranked = [h for h in titles if h.get("match") == "exact_title"]
    ranked.extend(h for pair in zip_longest(titles, passages) for h in pair if h)
    rows = {}
    for hit in ranked:
        rows.setdefault(hit["circular_id"], hit)
        if len(rows) == 10:
            break
    passages = [p for p in passages if p["circular_id"] in rows]
    covered = {p["circular_id"] for p in passages}
    missing = [cid for cid in rows if cid not in covered][:3]
    if missing:
        try:
            leading = rt.chunks_for(missing, per=3)
            passages = [p for p in leading if p["circular_id"] in missing
                        and p["id"] == rows[p["circular_id"]]["id"]] + passages
        except Exception as exc:
            logger.warning("Fallback document retrieval failed", exc_info=True)
            warnings.append(f"fallback document retrieval failed: {type(exc).__name__}")
    return list(rows.values()), passages[:15]
