from __future__ import annotations

import json
import logging
import time
from datetime import datetime
from typing import Any, Sequence
from pypdf import filters
from config import Config
from ingestion.indexer.dto import IndexDocument, SearchHit
from ingestion.indexer.embedding_provider import EmbeddingProvider, NoOpEmbeddingProvider

try:
    from ranx import Run
    from ranx.fusion import rrf
    RANX_AVAILABLE = True
except ImportError:
    RANX_AVAILABLE = False

# Defaults for batched bulk indexing. Tuned at the call site by passing
# overrides to bulk_index_batches(); kept as module-level constants so the
# defaults are visible in the function signature rather than scattered
# across Config / env vars.
_DEFAULT_BULK_CHUNK_SIZE = 100
_DEFAULT_BULK_BATCH_RETRIES = 3
_DEFAULT_BULK_RETRY_BACKOFF_SECONDS = 2.0

DEFAULT_INDEX_MAPPING: dict[str, Any] = {
    "mappings": {
        "properties": {
            "chunk_id": {"type": "keyword"},
            "circular_db_id": {"type": "keyword"},
            "circular_id": {"type": "keyword"},
            "asset_id": {"type": "keyword"},
            "asset_role": {"type": "keyword"},
            "source": {"type": "keyword"},
            "title": {"type": "text", "analyzer": "english_analyzer"},
            "department": {"type": "keyword"},
            "issue_date": {"type": "date"},
            "applicable_to_nse": {"type": "boolean"},
            "full_reference": {"type": "text"},
            "url": {"type": "keyword", "index": False},
            "pdf_url": {"type": "keyword", "index": False},
            "file_path": {"type": "keyword"},
            "archive_member_path": {"type": "keyword"},
            "content_hash": {"type": "keyword"},
            "chunk_index": {"type": "integer"},
            "chunk_text": {"type": "text", "analyzer": "english_analyzer"},
            "chunk_text_contextual": {"type": "text"},
            "embedding": {
                "type": "dense_vector",
                "dims": 256,
                "index": True,
                "similarity": "cosine",
            },
            "indexed_at": {"type": "date"},
        }
    }
}


DEFAULT_INDEX_SETTINGS: dict[str, Any] = {
    "analysis": {
        "filter": {
            "english_stop": {
                "type": "stop",
                "stopwords": "_english_",
            },
            "english_stemmer": {
                "type": "stemmer",
                "language": "english",
            },
            "english_possessive_stemmer": {
                "type": "stemmer",
                "language": "possessive_english",
            },
        },
        "analyzer": {
            "english_analyzer": {
                "type": "custom",
                "tokenizer": "standard",
                "filter": [
                    "lowercase",
                    "english_possessive_stemmer",
                    "english_stop",
                    "english_stemmer",
                ],
            }
        },
    }
}


# ── Topic keyword queries (grammar: app.notifications.keyword_syntax) ─────
# Clause assembly lives here because the shapes encode index-schema
# knowledge (the fields constant). The grammar import is deferred so
# standalone ingestion runs that only index never import the Flask app.
_KEYWORD_FIELDS = ["title^2", "chunk_text"]


def _keyword_atom_clause(text: str, phrase: bool) -> dict[str, Any]:
    mm: dict[str, Any] = {"query": text, "fields": _KEYWORD_FIELDS}
    if phrase:
        mm["type"] = "phrase"
    else:
        mm["operator"] = "and"
    return {"multi_match": mm}


def _keyword_alternative_clause(atoms: tuple[Any, ...]) -> dict[str, Any]:
    # Consecutive bare atoms merge into one multi_match: multi_match with
    # operator=and requires the words in the SAME field, while separate
    # clauses would let them straddle title and chunk_text.
    clauses: list[dict[str, Any]] = []
    bare_run: list[str] = []

    def flush() -> None:
        if bare_run:
            clauses.append(_keyword_atom_clause(" ".join(bare_run), False))
            bare_run.clear()

    for atom in atoms:
        if atom.phrase:
            flush()
            clauses.append(_keyword_atom_clause(atom.text, True))
        else:
            bare_run.append(atom.text)
    flush()

    if len(clauses) == 1:
        return clauses[0]
    return {"bool": {"must": clauses}}


def build_keywords_query(keywords: Sequence[str], filters: list[dict[str, Any]]) -> dict[str, Any]:
    from app.notifications.keyword_syntax import parse_keywords

    parsed = parse_keywords(keywords)
    must: list[dict[str, Any]] = []
    for alternatives in parsed.groups:
        if len(alternatives) == 1:
            must.append(_keyword_alternative_clause(alternatives[0]))
        else:
            must.append({
                "bool": {
                    "should": [_keyword_alternative_clause(a) for a in alternatives],
                    "minimum_should_match": 1,
                }
            })
    if not must:
        must = [{"match_all": {}}]
    return {
        "bool": {
            "must": must,
            "must_not": [_keyword_atom_clause(a.text, a.phrase) for a in parsed.exclusions],
            "filter": filters,
        }
    }


class ElasticsearchClient:
    """Thin wrapper around the official Elasticsearch Python client."""

    def __init__(
        self,
        url: str,
        index_name: str,
        request_timeout_seconds: int = 30,
        username: str | None = None,
        password: str | None = None,
        embedding_provider: EmbeddingProvider | None = None,
        client: Any | None = None,
    ) -> None:
        self.index_name = index_name
        self.request_timeout_seconds = request_timeout_seconds
        # self._client = client
        self._url = url
        self._username = username
        self._password = password
        self.embedding_provider = embedding_provider or NoOpEmbeddingProvider()
        self.logger = logging.getLogger(__name__)
        if client is not None:
            self._client = client
        else:
            from elasticsearch import Elasticsearch  # type: ignore[import]
            client_kwargs: dict[str, Any] = {
                "request_timeout": self.request_timeout_seconds,
            }   
            if self._username:
                client_kwargs["basic_auth"] = (self._username, self._password or "")
            self._client = Elasticsearch(self._url, **client_kwargs)
              
    @property
    def client(self) -> Any:
        """Thin alias — returns the eagerly-built underlying ES client."""
        return self._client
  
    def _mapping(self) -> dict[str, Any]:
        mapping: dict[str, Any] = {
            "settings": DEFAULT_INDEX_SETTINGS,
            "mappings": {
                "properties": dict(DEFAULT_INDEX_MAPPING["mappings"]["properties"])
            }
        }
        if not self.embedding_provider.is_enabled:
            mapping["mappings"]["properties"].pop("embedding", None)
        else:
            mapping["mappings"]["properties"]["embedding"]["dims"] = (
                self.embedding_provider.dimensions
            )
        return mapping
    
    # Replaced with construction in init method
    # @property
    # def client(self) -> Any:
    #     if self._client is None:
    #         try:
    #             from elasticsearch import Elasticsearch  # type: ignore[import]
    #         except ImportError as exc:
    #             raise RuntimeError(
    #                 "elasticsearch is not installed. Install dependencies before running the indexer."
    #             ) from exc
    #         client_kwargs: dict[str, Any] = {
    #             "request_timeout": self.request_timeout_seconds,
    #         }
    #         if self._username:
    #             client_kwargs["basic_auth"] = (self._username, self._password or "")
    #         self._client = Elasticsearch(self._url, **client_kwargs)
    #     return self._client

    def setup_index(self) -> None:
        if self.client.indices.exists(index=self.index_name):
            return
        self.client.indices.create(index=self.index_name, **self._mapping())

    def delete_index(self) -> None:
        if not self.client.indices.exists(index=self.index_name):
            return
        self.client.indices.delete(index=self.index_name)

    def bulk_index(self, documents: list[IndexDocument]) -> tuple[int, int]:
        """One-shot bulk index (no batching, no retry). Prefer bulk_index_batches
        for production records with >100 chunks."""
        if not documents:
            return 0, 0

        try:
            from elasticsearch.helpers import bulk
        except ImportError as exc:
            raise RuntimeError(
                "elasticsearch is not installed. Install dependencies before running the indexer."
            ) from exc

        actions = [
            {
                "_op_type": "index",
                "_index": self.index_name,
                "_id": document.chunk_id,
                "_source": document.to_es_body(),
            }
            for document in documents
        ]
        success_count, errors = bulk(
            self.client,
            actions,
            raise_on_error=False,
            raise_on_exception=False,
        )
        failed_count = len(errors)
        return success_count, failed_count

    def bulk_index_batches(
        self,
        documents: list[IndexDocument],
        *,
        chunk_size: int = _DEFAULT_BULK_CHUNK_SIZE,
        max_retries: int = _DEFAULT_BULK_BATCH_RETRIES,
        base_backoff_seconds: float = _DEFAULT_BULK_RETRY_BACKOFF_SECONDS,
    ) -> tuple[int, int]:
        """Index documents in batches with per-batch retry on transport failures.
        Splits the documents into chunks of ``chunk_size`` (defaults to
        ``_DEFAULT_BULK_CHUNK_SIZE``) so each HTTP ``_bulk`` request stays
        small enough to finish within the client's ``request_timeout``. On
        transport-level failures (``ConnectionError``, ``ConnectionTimeout``),
        retries the batch up to ``max_retries`` times with exponential
        backoff. After retries are exhausted, raises the last exception so
        the caller can mark the record as failed.

        Returns ``(total_success_count, total_failed_doc_count)`` summed
        across batches. ``chunk_id`` is deterministic and ``_op_type="index"``,
        so retrying the same record upserts the same ``_id`` rather than
        creating duplicates.
        """
        if not documents:
            return 0, 0

        try:
            from elasticsearch.helpers import bulk  # type: ignore[import]
        except ImportError as exc:
            raise RuntimeError(
                "elasticsearch is not installed. Install dependencies before running the indexer."
            ) from exc

        actions = [
            {
                "_op_type": "index",
                "_index": self.index_name,
                "_id": document.chunk_id,
                "_source": document.to_es_body(),
            }
            for document in documents
        ]
        success_total = 0
        errors_total: list = []

        for batch_start in range(0, len(actions), chunk_size):
            batch = actions[batch_start : batch_start + chunk_size]
            batch_success, batch_errors = self._bulk_index_batch_with_retry(
                batch,
                max_retries=max_retries,
                base_backoff_seconds=base_backoff_seconds,
            )
            success_total += batch_success
            errors_total.extend(batch_errors)

        return success_total, len(errors_total)

    def _bulk_index_batch_with_retry(
        self,
        batch: list[dict[str, Any]],
        *,
        max_retries: int,
        base_backoff_seconds: float,
    ) -> tuple[int, list]:
        """Send a single batch to ES with retry on transport failures only.

        Per-doc errors (mapping rejections, version conflicts, doc-too-large)
        are NOT retried — they are returned immediately via the ``errors`` list.
        Only transport-level failures (``ConnectionError``, ``ConnectionTimeout``)
        trigger retry, because those are typically transient.
        """
        from elasticsearch.helpers import bulk  # type: ignore[import]
        from elastic_transport import ConnectionError as EsConnectionError
        from elastic_transport import ConnectionTimeout

        transient_errors = (EsConnectionError, ConnectionTimeout)
        last_exc: Exception | None = None

        for attempt in range(max_retries):
            try:
                success, errors = bulk(
                    self.client,
                    batch,
                    raise_on_error=False,
                    raise_on_exception=False,
                )
                if errors:
                    self._log_bulk_errors(batch, errors)
                return success, list(errors)
            except transient_errors as exc:
                last_exc = exc
                self.logger.warning(
                    "ES bulk batch failed attempt=%d/%d batch_size=%d error=%s",
                    attempt + 1,
                    max_retries,
                    len(batch),
                    exc,
                )
                if attempt < max_retries - 1:
                    time.sleep(base_backoff_seconds * (2 ** attempt))

        # All retries exhausted — surface to caller so the record is marked failed.
        assert last_exc is not None  # for type-checkers
        raise last_exc

    def _log_bulk_errors(
        self, batch: list[dict[str, Any]], errors: list[Any]
    ) -> None:
        """Log per-doc errors from a bulk indexing call.

        Each ``errors`` entry is shaped like
        ``{"<op>": {"_id": ..., "status": ..., "error": {"type": ..., "reason": ...}}}``
        where ``<op>`` is ``index`` / ``create`` / ``update`` / ``delete``.
        Some entries may be ``Exception`` instances when the underlying
        transport raised despite ``raise_on_exception=False``.

        Logs chunk_id, status, error type and reason. When type/reason are
        unavailable (some ES responses nest the error differently or omit it
        when JSON parsing fails for a doc), dumps the full ``info`` dict so
        the actual response shape is visible in the log.

        Chunk text is intentionally NOT included to keep logs small.
        """
        for err in errors:
            if isinstance(err, Exception):
                self.logger.error(
                    "ES bulk item raised exception=%s batch_size=%d",
                    err,
                    len(batch),
                )
                continue
            if not isinstance(err, dict):
                self.logger.error(
                    "ES bulk item returned unexpected shape=%r batch_size=%d",
                    err,
                    len(batch),
                )
                continue
            for op, info in err.items():
                if not isinstance(info, dict):
                    continue
                err_info = info.get("error")
                err_type: Any = None
                err_reason: Any = None
                if isinstance(err_info, dict):
                    err_type = err_info.get("type")
                    err_reason = err_info.get("reason")
                elif err_info is not None:
                    err_type = type(err_info).__name__
                    err_reason = str(err_info)

                if err_type is None and err_reason is None:
                    # Fall back to dumping the whole info dict — ES sometimes
                    # returns errors under a different key (e.g. caused_by) or
                    # omits the error block entirely when JSON parsing of the
                    # doc body fails.
                    self.logger.error(
                        "ES bulk doc failed op=%s _id=%s status=%s info=%s",
                        op,
                        info.get("_id"),
                        info.get("status"),
                        info,
                    )
                else:
                    self.logger.error(
                        "ES bulk doc failed op=%s _id=%s status=%s type=%s reason=%s",
                        op,
                        info.get("_id"),
                        info.get("status"),
                        err_type,
                        err_reason,
                    )

    def search(
        self,
        query: str,
        metadata: dict[str, Any] | None = None,
        size: int = 40,
        strategy: str = "hybrid",
    ) -> list[SearchHit]:
        metadata = metadata or {}
        strategy = strategy.lower()
        filters = self._build_filters(metadata)
        bm25_query = self._build_bm25_query(query, filters)
        query_vector = None
        if strategy != "bm25":
            query_vector = self.embedding_provider.embed_query(query)

        search_kwargs: dict[str, Any] = {
            "index": self.index_name,
            "size": size,
        }
        if strategy == "bm25":
            exact_query = self._build_exact_match_query(query, filters)
            self.logger.info("Executing exact match ES query:\n%s", json.dumps(exact_query, indent=2))
            exact_response = self.client.search(index=self.index_name, query=exact_query, size=size)
            self.logger.info("Exact match raw response total: %s, hit_count: %d",
                exact_response.get("hits", {}).get("total"), len(exact_response.get("hits", {}).get("hits", [])))
            exact_hits = self._parse_hits(exact_response)
            self.logger.info("Parsed exact_hits count: %d", len(exact_hits))

            if exact_hits:
                hits = self._deduplicate_by_circular_id(exact_hits)
                return hits

            bm25_query = self._build_bm25_query(query, filters)
            self.logger.info("BM25 ES query:\n%s", json.dumps(bm25_query, indent=2))
            bm25_response = self.client.search(index=self.index_name, query=bm25_query, size=size)
            total = bm25_response.get("hits", {}).get("total", {})
            hits_list = bm25_response.get("hits", {}).get("hits", [])
            self.logger.info("BM25 raw ES response total: %s, hit_count: %d", total, len(hits_list))
            if hits_list:
                for h in hits_list[:3]:
                    self.logger.info("BM25 hit: _id=%s, source=%s, title=%s, score=%s",
                        h.get("_id"), h.get("_source", {}).get("source"),
                        h.get("_source", {}).get("title"), h.get("_score"))
            hits = self._parse_hits(bm25_response)
            hits = self._deduplicate_by_circular_id(hits)
            return hits
        elif strategy == "vector":
            if query_vector is None:
                search_kwargs["query"] = bm25_query
                response = self.client.search(**search_kwargs)
                hits = [
                    SearchHit(
                        es_id=hit.get("_id"),
                        score=hit.get("_score"),
                        document=IndexDocument.from_es_source(hit.get("_source", {})),
                    )
                    for hit in response.get("hits", {}).get("hits", [])
                ]
            else:
                search_kwargs["knn"] = self._build_knn(query_vector, size, filters)
                response = self.client.search(**search_kwargs)
                hits = [
                    SearchHit(
                        es_id=hit.get("_id"),
                        score=hit.get("_score"),
                        document=IndexDocument.from_es_source(hit.get("_source", {})),
                    )
                    for hit in response.get("hits", {}).get("hits", [])
                ]
        else:
            if query_vector is not None:
                # Added by Vinayak
                # Previous code used `size` for both retriever fetch size and final output size —
                # this collapsed the RRF window into the caller's requested size, defeating fusion.
                # e.g. with size=40: both retrievers fetched only 40 docs, fused, trimmed to 40 — no reranking benefit.
                # Fix: retrievers now fetch rrf_size (wide window) for fusion, final trim uses `size` (caller's count).
                # Fix: _build_knn now receives rrf_size as k, not size — KNN and BM25 pools are now symmetric.
                # Fix: hits[:rrf_size] replaced with hits[:size] — previously returned up to rrf_size hits ignoring caller's size.
                # Invariant: ES_KNN_NUM_CANDIDATES > rrf_size > size (e.g. 1000 > 100 > 40)

                rrf_size = Config.ES_RRF_WINDOW_SIZE  # wide fetch window, must be > size

                # BM25 fetches rrf_size candidates — wide pool for fusion quality
                self.logger.info("Executing BM25 search with query: %s, filters: %s, size: %d, bm25_query: %s", query, filters, rrf_size, bm25_query)

                bm25_response = self.client.search(
                    index=self.index_name,
                    query=bm25_query,
                    size=rrf_size,
                )

                self.logger.info("BM25 search returned %d hits", bm25_response.get("hits", {}).get("total", {}).get("value", 0))
                knn_query = self._build_knn(query_vector, rrf_size, filters)
                self.logger.info("Executing KNN search: filters=%s, size=%d, knn=%s", filters, rrf_size, {k: v for k, v in knn_query.items() if k != "query_vector"})
                knn_response = self.client.search(
                    index=self.index_name,
                    knn=knn_query,
                    size=rrf_size,
                )

                self.logger.info("KNN search returned %d hits", knn_response.get("hits", {}).get("total", {}).get("value", 0))

                # Parse BM25 results
                bm25_hits = [
                    SearchHit(
                        es_id=hit.get("_id"),
                        score=hit.get("_score"),
                        document=IndexDocument.from_es_source(hit.get("_source", {})),
                    )
                    for hit in bm25_response.get("hits", {}).get("hits", [])
                ]

                # Parse KNN results
                knn_hits = [
                    SearchHit(
                        es_id=hit.get("_id"),
                        score=hit.get("_score"),
                        document=IndexDocument.from_es_source(hit.get("_source", {})),
                    )
                    for hit in knn_response.get("hits", {}).get("hits", [])
                ]

                # Fuse BM25 and KNN pools using Reciprocal Rank Fusion
                # k=ES_RRF_RANK_CONSTANT is the rank constant in 1/(k+rank) formula — unrelated to fetch size
                hits = self._combine_with_rrf(bm25_hits, knn_hits, k=Config.ES_RRF_RANK_CONSTANT)
                hits = hits[:size]  # trim fused results to caller's requested size

                
            else:
                # Fallback to BM25 only if no query vector
                search_kwargs["query"] = bm25_query
                response = self.client.search(**search_kwargs)
                hits = [
                    SearchHit(
                        es_id=hit.get("_id"),
                        score=hit.get("_score"),
                        document=IndexDocument.from_es_source(hit.get("_source", {})),
                    )
                    for hit in response.get("hits", {}).get("hits", [])
                ]

        return hits

    def search_circulars_page(
        self, query: str, *, scope: str, mode: str, metadata: dict[str, Any],
        limit: int, offset: int, sort: str = "score",
    ) -> tuple[list[dict], int]:
        """Sort one hit per circular and count distinct UUIDs on the same snapshot."""
        if sort not in {"score", "date"}:
            raise ValueError("sort must be score or date.")
        clauses = []
        highlights = {}
        for name, field, boost in (
            ("title", "title", 3), ("content", "chunk_text", 1), ("reference", "full_reference", 5),
        ):
            if scope not in ("all", name):
                continue
            options = {"query": query, "_name": name, "boost": boost}
            if mode == "phrase":
                clauses.append({"match_phrase": {field: options}})
            elif scope == "reference":
                reference_query = {"query": query, "operator": "and"}
                clauses.append({"bool": {
                    "_name": name,
                    "should": [
                        {"match": {field: {**reference_query, "boost": boost}}},
                        {"match_bool_prefix": {field: reference_query}},
                    ],
                    "minimum_should_match": 1,
                }})
            else:
                clauses.append({"match": {field: {**options, "operator": "and"}}})
            if name != "content":
                highlights[field] = {"number_of_fragments": 0}

        filters = self._build_filters(metadata)
        filters.append({"exists": {"field": "circular_db_id"}})
        search_query = {"bool": {"filter": filters, "should": clauses, "minimum_should_match": 1}}
        markers = {"encoder": "html", "pre_tags": ["<mark>"], "post_tags": ["</mark>"]}
        collapse = {"field": "circular_db_id"}
        if scope in ("all", "content"):
            collapse["inner_hits"] = {
                "name": "passages", "size": 3,
                "_source": ["chunk_id", "chunk_index", "asset_id"],
                "highlight": {**markers, "fields": {
                    "chunk_text": {"fragment_size": 200, "number_of_fragments": 1},
                }},
            }

        sort_fields = [{"_score": "desc"}, {"issue_date": "desc"}]
        if sort == "date":
            sort_fields.reverse()
        page = {
            "from_": offset, "size": limit, "collapse": collapse,
            "sort": [*sort_fields, {"circular_db_id": "asc"}],
            "track_scores": True,
            "source": [
                "circular_db_id", "circular_id", "source", "department", "issue_date",
                "full_reference", "title", "applicable_to_nse",
            ],
        }
        if highlights:
            page["highlight"] = {**markers, "fields": highlights}

        # hits.total counts chunks even with collapse. Only the first batch needs hits.
        groups = {"size": 1000, "sources": [{"id": {"terms": {"field": "circular_db_id"}}}]}
        pit = self.client.open_point_in_time(index=self.index_name, keep_alive="1m")["id"]
        total = 0
        try:
            while True:
                result = self.client.search(
                    pit={"id": pit, "keep_alive": "1m"}, query=search_query,
                    aggs={"ids": {"composite": groups}},
                    track_total_hits=False, allow_partial_search_results=False, **page,
                )
                pit = result.get("pit_id", pit)
                if result.get("timed_out"):
                    raise TimeoutError("Circular search timed out")
                if total == 0:
                    items = [self._circular_item(hit) for hit in result["hits"]["hits"]]
                batch = result["aggregations"]["ids"]
                total += len(batch["buckets"])
                if len(batch["buckets"]) < groups["size"] or not batch.get("after_key"):
                    return items, total
                groups["after"] = batch["after_key"]
                page = {"size": 0}
        finally:
            self.client.close_point_in_time(id=pit)

    @staticmethod
    def _circular_item(hit: dict) -> dict:
        item = hit["_source"].copy()
        item["id"] = item.pop("circular_db_id")
        highlights = hit.get("highlight", {})
        fields = set(hit["matched_queries"])
        passages = hit.get("inner_hits", {}).get("passages", {})
        snippets = {}
        for chunk in passages.get("hits", {}).get("hits", []):
            if "content" not in chunk["matched_queries"]:
                continue
            fields.add("content")
            for text in chunk.get("highlight", {}).get("chunk_text", []):
                snippets.setdefault(text, {**chunk["_source"], "text": text})
        item["match"] = {
            "score": hit["_score"],
            "matched_fields": [name for name in ("title", "content", "reference") if name in fields],
            "title_highlight": highlights.get("title", [None])[0] if "title" in fields else None,
            "reference_highlight": highlights.get("full_reference", [None])[0] if "reference" in fields else None,
            "snippets": list(snippets.values()),
        }
        return item

    def search_bm25_v2(
        self,
        query: str,
        *,
        source: str | None = None,
        sort: str = "score",
        size: int = 40,
        match_mode: str = "keyword",
    ) -> list[SearchHit]:
        """Pure BM25 search with operator=or, server-side collapse on circular_db_id.

        Unlike the ``bm25`` strategy in :meth:`search`, this method:
          * skips the exact-match pre-step,
          * sends a single match query against ``chunk_text`` with operator ``or``,
          * collapses on ``circular_db_id`` server-side (one hit per circular),
          * returns ES highlights with ``<<`` / ``>>`` markers.

        Args:
            query: Raw user query (analyzed via the field's ``english_analyzer``).
            source: Optional source filter, e.g. ``"NSE"`` or ``"SEBI"``. ``None`` = no filter.
            sort: ``"score"`` (default, relevance desc) or ``"date"`` (issue_date desc, score tie-breaker).
            size: Max hits to return. Defaults to 40.

        Returns:
            List of :class:`SearchHit`, at most one per ``circular_db_id``.

        Raises:
            ValueError: If ``sort`` is not ``"score"`` or ``"date"``.
        """
        if sort not in ("score", "date"):
            raise ValueError(f"sort must be 'score' or 'date', got {sort!r}")

        if match_mode not in ("keyword", "title", "phrase"):
            raise ValueError(
                f"match_mode must be 'keyword', 'title', or 'phrase', got {match_mode!r}"
            )


        filters: list[dict[str, Any]] = []
        if source:
            filters.append({"terms": {"source": [source.upper()]}})

        # es_query: dict[str, Any] = {
        #     "bool": {
        #         "must": [
        #             {
        #                 "match": {
        #                     "chunk_text": {
        #                         "query": query,
        #                         "operator": "or",
        #                     }
        #                 }
        #             }
        #         ],
        #         "filter": filters,
        #     }
        # }

        if match_mode == "title":
            es_query = self._build_v2_title_query(query, filters)
            highlight_fields: dict[str, Any] = {
                "title": {"number_of_fragments": 0}
            }
        elif match_mode == "phrase":
            es_query = self._build_v2_phrase_query(query, filters)
            highlight_fields = {
                "chunk_text": {"number_of_fragments": 1, "fragment_size": 400}
            }
        else:
            es_query = self._build_v2_keyword_query(query,filters)
            highlight_fields = {
                "chunk_text": {"number_of_fragments": 1, "fragment_size": 400}
            }

        sort_clause: list[dict[str, Any]]
        if sort == "date":
            sort_clause = [
                {"issue_date": {"order": "desc"}},
                {"_score": {"order": "desc"}},
            ]
        else:
            sort_clause = [
                {"_score": {"order": "desc"}},
                {"issue_date": {"order": "desc"}},
            ]

        highlight_clause: dict[str, Any] = {
            "pre_tags": ["<mark>"],
            "post_tags": ["</mark>"],
            "fields": highlight_fields
        }

        self.logger.info(
            "Executing BM25v2 search: query=%r, source=%s, sort=%s, match_mode=%s, size=%d",
            query, source or "ALL", sort, match_mode, size,
        )
        response = self.client.search(
            index=self.index_name,
            query=es_query,
            sort=sort_clause,
            collapse={"field": "circular_db_id"},
            highlight=highlight_clause,
            size=size,
        )
        self.logger.info(
            "BM25v2 raw ES response total: %s, hit_count: %d",
            response.get("hits", {}).get("total"),
            len(response.get("hits", {}).get("hits", [])),
        )

        return self._parse_hits(response)

    def _build_v2_keyword_query(
            self, query: str, filters: list[dict[str, Any]]
        ) -> dict[str, Any]:
            """Loose OR match over chunk body text — the original bm25v2 behaviour."""
            return {
                "bool": {
                    "must": [
                        {
                            "match": {
                                "chunk_text": {
                                    "query": query,
                                    "operator": "or",
                                }
                            }
                        }
                    ],
                "filter": filters,
            }
        }

    def _build_v2_phrase_query(
        self, query: str, filters: list[dict[str, Any]]
    ) -> dict[str, Any]:
        """Contiguous phrase match (slop=0) on chunk_text.

        Returns only docs where the query terms appear adjacent and in order —
        no word gaps, no reordering. Most precise of the three match modes
        (keyword = OR, phrase = strict adjacency, title = title-scoped).
        """
        return {
            "bool": {
                "must": [
                    {
                        "match_phrase": {
                            "chunk_text": {
                                "query": query,
                                "slop": 0,
                            }
                        }
                    }
                ],
                "filter": filters,
            }
        }

    def _build_v2_title_query(
        self, query: str, filters: list[dict[str, Any]]
    ) -> dict[str, Any]:
        """Title lookup: typo-tolerant OR match, with exact-phrase titles boosted.

        ``minimum_should_match`` of ``"2<70%"`` requires every term for queries of
        two terms or fewer, and 70% beyond that. Without it a four-word query
        matching only the word "listing" still qualifies, dragging in unrelated
        circulars. ``fuzziness`` is valid only on the ``match`` clause —
        ``match_phrase`` rejects it — so the boost clause stays literal.
        """
        return {
            "bool": {
                "must": [
                    {
                        "match": {
                            "title": {
                                "query": query,
                                "operator": "or",
                                "minimum_should_match": "2<70%",
                                "fuzziness": "AUTO",
                            }
                        }
                    }
                ],
                "should": [
                    {"match_phrase": {"title": {"query": query, "boost": 5}}}
                ],
                "filter": filters,
            }
        }

    def search_any_keywords(
        self,
        keywords: list[str],
        *,
        sources: list[str] | None = None,
        since: datetime | None = None,
        size: int = 50,
    ) -> list[SearchHit]:
        """Chunks matching the topic's keyword query, one hit per circular.

        Keywords support the topic query syntax (see keyword_syntax):
        comma-separated groups AND together, OR/| alternates inside a group,
        "quotes" make an exact phrase, -term/NOT term exclude globally.
        """
        filters: list[dict[str, Any]] = []
        if sources:
            filters.append({"terms": {"source": [s.upper() for s in sources]}})
        if since is not None:
            # issue_date is day-granular: floor to the cutoff day so circulars
            # issued that day count as inside the window.
            filters.append({"range": {"issue_date": {"gte": since.date().isoformat()}}})

        es_query = build_keywords_query(keywords, filters)

        response = self.client.search(
            index=self.index_name,
            query=es_query,
            sort=[{"issue_date": {"order": "desc"}}, {"_score": {"order": "desc"}}],
            collapse={"field": "circular_db_id"},
            size=size,
        )
        return self._parse_hits(response)

    def _build_filters(self, metadata: dict[str, Any]) -> list[dict[str, Any]]:
        filters: list[dict[str, Any]] = []
        for key, value in metadata.items():
            if key == "from_date":
                filters.append({"range": {"issue_date": {"gte": value, "format": "yyyy-MM-dd" if "T" not in str(value) else "strict_date_optional_time"}}})
            elif key == "to_date":
                filters.append({"range": {"issue_date": {"lte": value, "format": "yyyy-MM-dd" if "T" not in str(value) else "strict_date_optional_time"}}})
            elif key == "applicable_to_nse":
                filters.append({"term": {"applicable_to_nse": value}})
            elif key == "source":
                vals = value if isinstance(value, list) else [value]
                filters.append({"terms": {key: [v.upper() for v in vals]}})
            elif value:
                filters.append({"terms": {key: value if isinstance(value, list) else [value]}})
        return filters

    def _parse_hits(self, response: dict[str, Any]) -> list[SearchHit]:
        return [
            SearchHit(
                es_id=hit.get("_id"),
                score=hit.get("_score"),
                document=IndexDocument.from_es_source(hit.get("_source", {})),
                highlights=hit.get("highlight"),
            )
            for hit in response.get("hits", {}).get("hits", [])
        ]

    def _deduplicate_by_circular_id(self, hits: list[SearchHit]) -> list[SearchHit]:
        best_per_doc: dict[str, SearchHit] = {}
        for hit in hits:
            circ_id = hit.document.circular_id
            if circ_id not in best_per_doc or hit.score > best_per_doc[circ_id].score:
                best_per_doc[circ_id] = hit
        result = list(best_per_doc.values())
        result.sort(key=lambda h: h.score, reverse=True)
        return result

    def _build_exact_match_query(self, query: str, filters: list[dict[str, Any]]) -> dict[str, Any]:
        """Build query that only matches exact/near-exact circular_id, title, or full_reference."""
        return {
            "bool": {
                "filter": filters,
                "should": [
                    {"term": {"circular_id": {"value": query, "boost": 10}}},
                    {"match_phrase": {"title": {"query": query, "boost": 5}}},
                    {"match_phrase": {"full_reference": {"query": query, "boost": 5}}},
                ],
                "minimum_should_match": 1,
            }
        }

    def _build_keyword_fallback_query(self, query: str, filters: list[dict[str, Any]]) -> dict[str, Any]:
        """Keyword-only fallback when exact match yields no results."""
        return self._build_bm25_query(query, filters)

    def _build_bm25_query(self, query: str, filters: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            "bool": {
                "should": [
                    # High boost for circular_id (exact match)
                    {"match": {"circular_id": {"query": query, "boost": 5}}},
                    {"match": {"full_reference": {"query": query, "boost": 5}}},
                    # High boost for contextual chunks
                    {"match": {"chunk_text_contextual": {"query": query, "boost": 3}}},
                    # multi_match for other fields
                    {
                        "multi_match": {
                            "query": query,
                            "fields": [
                                "chunk_text^2",         # raw text
                                "title^2",              # title
                                # "department",           # department
                                # "source" removed — keyword field, use filter for exact match
                            ],
                            "type": "best_fields",
                            "tie_breaker": 0.3
                        }
                    },
                ],
                "minimum_should_match": 1,
                "filter": filters,
            }
        }

    # def _build_knn(
    #     self, query_vector: list[float], size: int, filters: list[dict[str, Any]]
    # ) -> dict[str, Any]:
    #     knn: dict[str, Any] = {
    #         "field": "embedding",
    #         "query_vector": query_vector,
    #         "k": size,
    #         "num_candidates": max(size * 3, 50),
    #     }
    #     if filters:
    #         knn["filter"] = filters
    #     return knn
    

    # Added by Vinayak
    # Previous code used `size` as parameter name (misleading — it's the ES ANN return count, not caller output size)
    # Previous code computed num_candidates dynamically as max(size * 3, 50) — too small for 80k corpus, wrong base value
    # Fix: renamed parameter to `k` to clarify intent
    # Fix: num_candidates now reads from Config.ES_KNN_NUM_CANDIDATES (stable, corpus-aware value set once in Config)
    # Fix: added validation — ES hard-requires num_candidates > k, previously this was silently violated
    # Invariant: ES_KNN_NUM_CANDIDATES > ES_RRF_WINDOW_SIZE > size (e.g. 1000 > 100 > 40)
    def _build_knn(
        self,
        query_vector: list[float],
        k: int,
        filters: list[dict[str, Any]],
    ) -> dict[str, Any]:
        num_candidates = Config.ES_KNN_NUM_CANDIDATES

        if num_candidates <= k:
            raise ValueError(
                f"ES_KNN_NUM_CANDIDATES ({num_candidates}) must be greater than "
                f"k ({k}). Increase ES_KNN_NUM_CANDIDATES in Config."
            )

        knn: dict[str, Any] = {
            "field": "embedding",
            "query_vector": query_vector,
            "k": k,
            "num_candidates": num_candidates,
        }
        if filters:
            knn["filter"] = filters
        return knn


    def _combine_with_rrf(
        self,
        bm25_hits: list[SearchHit],
        knn_hits: list[SearchHit],
        k: int = 60,
    ) -> list[SearchHit]:
        if not RANX_AVAILABLE:
            self.logger.warning("ranx not available, falling back to BM25 results")
            return bm25_hits

        if not bm25_hits and not knn_hits:
            return []

        query_id = "q_1"
        runs: list[Run] = []

        if bm25_hits:
            runs.append(Run(
                {query_id: {hit.es_id: hit.score if hit.score is not None else 0.0 for hit in bm25_hits}},
                name="bm25",
            ))
        else:
            self.logger.debug("BM25 returned no hits; fusing KNN only")

        if knn_hits:
            runs.append(Run(
                {query_id: {hit.es_id: hit.score if hit.score is not None else 0.0 for hit in knn_hits}},
                name="knn",
            ))
        else:
            self.logger.debug("KNN returned no hits; fusing BM25 only")

        fused_run = rrf(runs, k=k)
        fused_results = fused_run[query_id]

        doc_map: dict[str, SearchHit] = {
            hit.es_id: hit
            for hit in knn_hits + bm25_hits
        }

        output: list[SearchHit] = []
        for doc_id, fused_score in sorted(fused_results.items(), key=lambda x: x[1], reverse=True):
            hit = doc_map.get(doc_id)
            if hit is None:
                self.logger.warning("RRF doc_id %s missing from retrievers — skipping", doc_id)
                continue
            output.append(SearchHit(
                es_id=hit.es_id,
                score=fused_score,
                document=hit.document,
            ))

        return output

    def delete_documents_for_record(self, circular_db_id: str) -> None:
        self.client.delete_by_query(
            index=self.index_name,
            query={"term": {"circular_db_id": circular_db_id}},
            conflicts="proceed",
            refresh=True,
        )

    def delete_stale_documents_for_record(
        self, circular_db_id: str, active_chunk_ids: list[str]
    ) -> None:
        query: dict[str, Any] = {"term": {"circular_db_id": circular_db_id}}
        if active_chunk_ids:
            query = {
                "bool": {
                    "must": [{"term": {"circular_db_id": circular_db_id}}],
                    "must_not": [{"terms": {"chunk_id": active_chunk_ids}}],
                }
            }
        self.client.delete_by_query(
            index=self.index_name,
            query=query,
            conflicts="proceed",
            refresh=True,
        )

    def update_applicable_to_nse(self, circular_db_id: str, applicable: bool) -> None:
        """Update applicable_to_nse on all ES chunks for a given circular_db_id."""
        self.client.update_by_query(
            index=self.index_name,
            query={"term": {"circular_db_id": circular_db_id}},
            script={
                "source": "ctx._source.applicable_to_nse = params.value",
                "params": {"value": applicable}
            },
            refresh=True,
        )
        self.logger.info("Updated applicable_to_nse in ES: circular_db_id=%s applicable=%s", circular_db_id, applicable)
