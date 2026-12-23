"""Browse, search, and retrieve circulars and their documents."""
from __future__ import annotations

import logging
import re
from datetime import date
from io import BytesIO
from typing import Any
from uuid import UUID

from elastic_transport import ApiError, ConnectionTimeout, TransportError
from elasticsearch import BadRequestError
from flask import jsonify, request, send_file
from app.services.circular_graph_service import CircularGraphService
from app.dto.circular_dto import CircularListResponseDTO, CircularSummaryDTO, SignatoryDTO
from app.dto.search_result_dto import search_hit_to_dict
from app.routes._helpers import serialize_circular_record, _parse_iso_date
from db.postgres_client import get_postgres_client
from ingestion.indexer.es_provider import get_es_client
from ingestion.repository import AssetRepository, CircularRepository
from utils.exchange_source import ExchangeSource

logger = logging.getLogger(__name__)


def register_routes(app, *, rag_generator) -> None:
    @app.get("/api/circulars/counts")
    def get_circular_counts():
        db_client = get_postgres_client()
        repository = CircularRepository(db_pool=db_client.get_pool())
        counts = repository.get_source_counts(("NSE", "SEBI"))
        nse_count = counts.get("NSE", 0)
        sebi_count = counts.get("SEBI", 0)
        return {
            "nse": nse_count,
            "sebi": sebi_count,
            "total": nse_count + sebi_count,
        }

    @app.get("/api/circulars/record/<uuid:record_id>")
    def get_circular_details(record_id):
        db_client = get_postgres_client()
        repository = CircularRepository(db_pool=db_client.get_pool())

        record = repository.get_record_by_id(record_id)
        if record is None:
            return {"error": "Circular not found.", "record_id": str(record_id)}, 404
        return serialize_circular_record(record)

    @app.get("/api/circulars/lookup")
    def lookup_circulars():
        raw_q = request.args.get("q", "").strip()
        if not raw_q:
            return {"error": "q query parameter is required."}, 400

        raw_field = request.args.get("field", "").strip()
        if not raw_field:
            return {
                "error": (
                    "field query parameter is required. "
                    f"Must be one of {list(CircularRepository.LOOKUP_FIELDS)}."
                )
            }, 400

        if raw_field not in CircularRepository.LOOKUP_FIELDS:
            return {
                "error": (
                    f"Invalid field {raw_field!r}. "
                    f"Must be one of {list(CircularRepository.LOOKUP_FIELDS)}."
                )
            }, 400

        # The source parameter can be repeated.

        raw_sources = [
            value.strip().upper()
            for value in request.args.getlist("source")
            if value.strip()
        ]

        sources: list[ExchangeSource] | None = None

        if raw_sources:
            try:
                sources = [
                    ExchangeSource(value)
                    for value in raw_sources
                ]
            except ValueError:
                allowed = ", ".join(
                    f"'{source.value}'" for source in ExchangeSource
                )
                return {"error": f"source must be {allowed}."}, 400

        from_date = _parse_iso_date(
            request.args.get("from_date", "").strip(),
            "from_date",
        )
        if isinstance(from_date, tuple):
            return from_date

        to_date = _parse_iso_date(
            request.args.get("to_date", "").strip(),
            "to_date",
        )
        if isinstance(to_date, tuple):
            return to_date

        raw_applicable = (
            request.args.get("applicable_to_nse", "").strip() or None
        )

        if raw_applicable is None:
            applicable_to_nse = None
        elif raw_applicable.lower() in ("true", "false"):
            applicable_to_nse = raw_applicable.lower() == "true"
        else:
            return {
                "error": "applicable_to_nse must be 'true' or 'false'."
            }, 400

        # Accept free-text departments as in the circular list.
        department = request.args.get("department", "").strip() or None

        db_client = get_postgres_client()
        repository = CircularRepository(db_pool=db_client.get_pool())

        try:
            matches = repository.lookup(
                raw_q,
                field=raw_field,
                limit=100,
                sources=sources,
                from_date=from_date,
                to_date=to_date,
                applicable_to_nse=applicable_to_nse,
                department=department,
            )
        except ValueError as exc:
            return {"error": str(exc)}, 400

        return {
            "query": raw_q,
            "field": raw_field,
            "filters": {
                "sources": (
                    [source.value for source in sources]
                    if sources
                    else None
                ),
                "from_date": from_date.isoformat() if from_date else None,
                "to_date": to_date.isoformat() if to_date else None,
                "applicable_to_nse": applicable_to_nse,
                "department": department,
            },
            "matches": [
                {
                    "id": match["id"],
                    "matchedField": match["matched_field"],
                    "matchedValue": match["matched_value"],
                }
                for match in matches
            ],
            "count": len(matches),
        }


    @app.get("/api/circulars/<uuid:record_id>/content")
    def get_circular_content(record_id):
        db_client = get_postgres_client()
        pool = db_client.get_pool()
        circular_repository = CircularRepository(db_pool=pool)
        record = circular_repository.get_record_by_id(record_id)
        if record is None:
            return {"error": "Circular not found.", "record_id": str(record_id)}, 404

        asset_repository = AssetRepository(db_pool=pool)
        asset = asset_repository.get_primary_asset(record_id)
        if asset is None:
            return {
                "error": "No PDF asset found for this circular.",
                "record_id": str(record_id),
            }, 404

        # Use the circular number as the PDF filename for both storage backends.
        circular_number = (record.full_reference or record.circular_id or str(record_id)).strip()
        safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", circular_number).strip("._-")
        filename = f"{safe_name[:180].rstrip('._-') or record_id}.pdf"
        file_path = asset.file_path

        if file_path.startswith("s3://"):
            from storage.s3_client import get_s3_client
            s3 = get_s3_client()
            try:
                file_content = s3.download_bytes(file_path)
            except Exception:
                return {
                    "error": "Failed to download PDF from storage.",
                    "record_id": str(record_id),
                }, 500

            return send_file(
                BytesIO(file_content),
                mimetype=asset.mime_type or "application/pdf",
                as_attachment=False,
                download_name=filename,
            )

        return send_file(
            file_path,
            mimetype=asset.mime_type or "application/pdf",
            as_attachment=False,
            download_name=filename,
        )

    # Search endpoints
    @app.post("/api/circulars/search/bm25")
    def search_circulars_bm25():
        body = request.get_json() or {}
        query = body.get("q", "").strip()
        strategy = "bm25"

        raw_source = body.get("source", "").strip().upper()
        if raw_source == "ALL":
            raw_source = ""
        from_date = body.get("from_date") or None
        to_date = body.get("to_date") or None

        if not query:
            return {"error": "Query parameter 'q' is required."}, 400

        search_metadata: dict[str, Any] = {}
        if raw_source:
            search_metadata["source"] = [raw_source]
        if from_date:
            search_metadata["from_date"] = from_date
        if to_date:
            search_metadata["to_date"] = to_date
        applicable_to_nse = body.get("applicable_to_nse")
        if applicable_to_nse is not None:
            search_metadata["applicable_to_nse"] = applicable_to_nse

        logger.info(
            "BM25 search request: query=%r, source=%s, from_date=%s, to_date=%s, applicable_to_nse=%s",
            query, raw_source or "ALL", from_date, to_date, applicable_to_nse,
        )

        try:
            import time
            search_start = time.perf_counter()
            results = get_es_client().search(query, search_metadata, strategy=strategy, size=10000)
            search_elapsed_ms = (time.perf_counter() - search_start) * 1000

            logger.info(
                "BM25 search completed: query=%r, results=%d, duration_ms=%.2f",
                query, len(results), search_elapsed_ms,
            )
        except ConnectionTimeout:
            logger.warning("Search timeout: query=%r", query)
            return {"error": "Search service is temporarily unavailable.",
                    "query": query, "results": []}, 503
        except Exception as e:
            logger.error("Search failed: query=%r, error=%s", query, e)
            return {"error": "Search service encountered an error.",
                    "query": query, "results": []}, 500

        return {
            "query": query,
            "strategy": strategy,
            "results": [search_hit_to_dict(result) for result in results],
        }

    @app.post("/api/circulars/search/bm25v2")
    def search_circulars_bm25v2():
        body = request.get_json() or {}
        query = body.get("q", "").strip()
        raw_source = body.get("source", "").strip().upper()
        if raw_source == "ALL":
            raw_source = ""
        sort = body.get("sort", "score").strip().lower()
        match_mode = body.get("match_mode", "keyword").strip().lower()

        if not query:
            return {"error": "Query parameter 'q' is required."}, 400
        if sort not in ("score", "date"):
            return {"error": "sort must be 'score' or 'date'."}, 400

        logger.info(
            "BM25v2 search request: query=%r, source=%s, sort=%s",
            query, raw_source or "ALL", sort,
        )

        try:
            results = get_es_client().search_bm25_v2(
                query, source=raw_source or None, sort=sort,match_mode=match_mode
                )
            if not results:
                logger.info("BM25v2 returned 0 hits: query=%r", query)
        except ConnectionTimeout:
            logger.warning("BM25v2 search timeout: query=%r", query)
            return {"error": "Search service is temporarily unavailable.",
                    "query": query, "results": []}, 503
        except ValueError as e:
            logger.warning("BM25v2 search invalid arg: query=%r, error=%s", query, e)
            return {"error": str(e), "query": query, "results": []}, 400
        except Exception as e:
            logger.error("BM25v2 search failed: query=%r, error=%s", query, e)
            return {"error": "Search service encountered an error.",
                    "query": query, "results": []}, 500

        return {
            "query": query,
            "strategy": "bm25v2",
            "source": raw_source or None,
            "sort": sort,
            "match_mode": match_mode,
            "results": [search_hit_to_dict(result) for result in results],
        }

    @app.post("/api/circulars/search/hybrid")
    def search_circulars_hybrid():
        body = request.get_json() or {}
        query = body.get("q", "").strip()
        strategy = "hybrid"

        raw_source = body.get("source", "").strip().upper()
        if raw_source == "ALL":
            raw_source = ""
        from_date = body.get("from_date") or None
        to_date = body.get("to_date") or None

        if not query:
            return {"error": "Query parameter 'q' is required."}, 400

        search_metadata: dict[str, Any] = {}
        if raw_source:
            search_metadata["source"] = [raw_source]
        if from_date:
            search_metadata["from_date"] = from_date
        if to_date:
            search_metadata["to_date"] = to_date
        applicable_to_nse = body.get("applicable_to_nse")
        if applicable_to_nse is not None:
            search_metadata["applicable_to_nse"] = applicable_to_nse

        logger.info(
            "Hybrid search request: query=%r, source=%s, from_date=%s, to_date=%s, applicable_to_nse=%s",
            query, raw_source or "ALL", from_date, to_date, applicable_to_nse,
        )

        try:
            import time
            search_start = time.perf_counter()
            results = get_es_client().search(query, search_metadata, strategy=strategy)
            search_elapsed_ms = (time.perf_counter() - search_start) * 1000
            logger.info(
                "Hybrid search completed: query=%r, results=%d, duration_ms=%.2f",
                query, len(results), search_elapsed_ms,
            )
        except ConnectionTimeout:
            logger.warning("Search timeout: query=%r", query)
            return {"error": "Search service is temporarily unavailable.",
                    "query": query, "results": []}, 503
        except Exception as e:
            logger.error("Search failed: query=%r, error=%s", query, e)
            return {"error": "Search service encountered an error.",
                    "query": query, "results": []}, 500

        try:
            import time
            rag_start = time.perf_counter()
            logger.info("Executing LLM search: strategy=%s", strategy)
            rag_answer = rag_generator.generate_answer(query, results)
            rag_elapsed_ms = (time.perf_counter() - rag_start) * 1000

            logger.info(
                "RAG answer generated: query=%r, strategy=%s, answer_length=%d, citations=%d, duration_ms=%.2f",
                query, strategy,
                len(rag_answer.answer) if rag_answer.answer else 0,
                len(rag_answer.citations),
                rag_elapsed_ms,
            )
            return {
                "query": query,
                "strategy": strategy,
                "answer": rag_answer.answer,
                "citations": [c.model_dump(mode="json") for c in rag_answer.citations],
            }
        except Exception as e:
            logger.warning("RAG failed, returning raw chunks: query=%r, error=%s", query, e)
            return {
                "query": query,
                "strategy": strategy,
                "results": [search_hit_to_dict(result) for result in results],
                "rag_error": str(e),
            }




    @app.get("/api/circulars")
    def list_circulars():
        raw_limit = request.args.get("limit", "20").strip()
        raw_offset = request.args.get("offset", "0").strip()

        try:
            limit = max(1, min(int(raw_limit), 100))
        except ValueError:
            return {"error": "limit must be an integer between 1 and 100."}, 400

        try:
            offset = max(0, int(raw_offset))
        except ValueError:
            return {"error": "offset must be a non-negative integer."}, 400

        # Repeat the source parameter to filter by multiple sources.
        raw_sources = [
            s.strip().upper()
            for s in request.args.getlist("source")
            if s.strip()
        ]
        sources: list[ExchangeSource] | None = None
        if raw_sources:
            try:
                sources = [ExchangeSource(value) for value in raw_sources]
            except ValueError:
                allowed = ", ".join(f"'{e.value}'" for e in ExchangeSource)
                return {"error": f"source must be {allowed}."}, 400

        raw_status = request.args.get("status", "").strip().upper() or None
        if raw_status and raw_status not in {"FETCHED", "DISCOVERED", "FAILED"}:
            return {"error": "status must be 'FETCHED', 'DISCOVERED', or 'FAILED'."}, 400

        raw_signatory = [s for s in request.args.getlist("signatory") if s.strip()]
        raw_from_date = request.args.get("from_date", "").strip() or None
        raw_to_date = request.args.get("to_date", "").strip() or None
        raw_applicable_to_nse = request.args.get("applicable_to_nse", "").strip() or None
        raw_department = request.args.get("department", "").strip() or None

        raw_circular_nos = [s for s in request.args.getlist("circular_no") if s.strip()]
        circular_nos: list[str] = []
        for value in raw_circular_nos:
            try:
                circular_nos.append(str(UUID(value)))
            except ValueError:
                return {"error": f"Invalid circular_no: {value!r}"}, 400

        from_date = None
        to_date = None
        if raw_from_date:
            try:
                from_date = date.fromisoformat(raw_from_date)
            except ValueError:
                return {"error": "from_date must be YYYY-MM-DD."}, 400
        if raw_to_date:
            try:
                to_date = date.fromisoformat(raw_to_date)
            except ValueError:
                return {"error": "to_date must be YYYY-MM-DD."}, 400

        applicable_to_nse = None
        if raw_applicable_to_nse is not None:
            if raw_applicable_to_nse.lower() == "true":
                applicable_to_nse = True
            elif raw_applicable_to_nse.lower() == "false":
                applicable_to_nse = False
            else:
                return {"error": "applicable_to_nse must be 'true' or 'false'."}, 400

        active_only = request.args.get("active_only", "false").strip().lower() == "true"

        def pagination(total):
            return {
                "limit": limit,
                "offset": offset,
                "total": total,
                "hasNext": offset + limit < total,
                "hasPrev": offset > 0,
            }

        search = request.args.get("search", "").strip()
        if search:
            scope = request.args.get("search_scope", "all").strip().lower()
            mode = request.args.get("match_mode", "keyword").strip().lower()
            sort = request.args.get("sort", "score").strip().lower()
            if scope not in {"all", "title", "content", "reference"}:
                return {"error": "search_scope must be all, title, content or reference."}, 400
            if mode not in {"keyword", "phrase"}:
                return {"error": "match_mode must be keyword or phrase."}, 400
            if sort not in {"score", "date"}:
                return {"error": "sort must be 'score' or 'date'."}, 400
            if raw_signatory or raw_status or active_only:
                return {"error": "Signatory, status and active_only are available only when browsing."}, 400

            metadata = {
                "source": raw_sources or None,
                "from_date": raw_from_date,
                "to_date": raw_to_date,
                "department": raw_department,
                "applicable_to_nse": applicable_to_nse,
                "circular_db_id": circular_nos or None,
            }
            try:
                items, total = get_es_client().search_circulars_page(
                    search, scope=scope, mode=mode, sort=sort, limit=limit, offset=offset,
                    metadata={k: v for k, v in metadata.items() if v is not None},
                )
            except BadRequestError:
                return {"error": "Cannot load this search page. Narrow your search or return to page one."}, 400
            except (ApiError, TransportError, TimeoutError):
                logger.exception("Circular search failed")
                return {"error": "Search is temporarily unavailable."}, 503

            return {
                "data": {"circulars": items},
                "pagination": pagination(total),
                "search": {"query": search, "scope": scope, "match_mode": mode, "sort": sort},
            }

        db_client = get_postgres_client()
        repository = CircularRepository(db_pool=db_client.get_pool())

        records, total = repository.list_paginated(
            limit=limit,
            offset=offset,
            sources=sources,
            from_date=from_date,
            to_date=to_date,
            applicable_to_nse=applicable_to_nse,
            signatory=raw_signatory,
            circular_nos=circular_nos,
            department=raw_department,
            active_only=active_only,
            status=raw_status,
        )

        items = [
            CircularSummaryDTO(
                id=r.id,
                source=r.source,
                circular_id=r.circular_id,
                full_reference=r.full_reference,
                department=r.department or None,
                title=r.title,
                issue_date=r.issue_date,
                applicable_to_nse=r.applicable_to_nse,
                status=r.status,
                url=r.url or None,
                signatories=[
                    SignatoryDTO(name=s["name"], designation=s["designation"])
                    for s in (r.signatory or [])
                ],
                is_active=r.is_active
            )
            for r in records
        ]

        response = CircularListResponseDTO(
            data={"circulars": items},
            pagination=pagination(total),
        )
        return response.model_dump()

    @app.get("/api/circulars/departments")
    def list_circular_departments():
        try:
            sources = ExchangeSource.parse_list(request.args.getlist("source"))
        except ValueError as exc:
            return {"error": str(exc)}, 400

        db_client = get_postgres_client()
        repository = CircularRepository(db_pool=db_client.get_pool())
        return {
            "sources": [s.value for s in sources] if sources else None,
            "items": [
                {"name": d} for d in repository.list_distinct_departments(sources)
            ],
        }

    @app.get("/api/circulars/<uuid:record_id>/summary")
    def get_circular_summary(record_id):
        from ingestion.repository.summary_repository import SummaryRepository
        db_client = get_postgres_client()
        repository = SummaryRepository(db_pool=db_client.get_pool())
        summary_text = repository.get_summary_text(record_id)
        if summary_text is None:
            return {"error": "Summary not found"}, 404
        return {"summary": summary_text}

    @app.get("/api/circulars/<uuid:record_id>/signatories")
    def get_circular_signatories(record_id):
        db_client = get_postgres_client()
        from ingestion.repository.circular_signatory_repository import CircularSignatoryRepository
        repo = CircularSignatoryRepository(db_client.get_pool())
        signatories = repo.get_signatories(record_id)
        return {
            "signatories": [
                {
                    "name": s.signatory_name,
                    "designation": s.signatory_designation,
                    "extracted_at": s.extracted_at.isoformat() if s.extracted_at else None,
                }
                for s in signatories
            ]
        }

    @app.get("/api/circulars/<uuid:record_id>/references")
    def get_circular_references(record_id):
        direction = request.args.get("direction", "both")
        if direction not in {"incoming", "outgoing", "both"}:
            return {"error": "direction must be incoming, outgoing, or both"}, 400

        try:
            depth = int(request.args.get("depth", "1"))
        except ValueError:
            return {"error": "depth must be an integer from 1 to 5"}, 400

        if not 1 <= depth <= 5:
            return {"error": "depth must be an integer from 1 to 5"}, 400

        service = CircularGraphService(get_postgres_client().get_pool())
        graph = service.get_reference_levels(record_id, direction, depth)

        if graph is None:
            return {"error": "Circular not found"}, 404

        return graph
