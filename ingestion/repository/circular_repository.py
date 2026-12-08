from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from json import loads as json_loads
import logging
import re
from typing import Any
from uuid import UUID

from utils.exchange_source import ExchangeSource


# Classifier is imported lazily inside upsert_circular() to avoid
# triggering the app package load (and its heavy dependencies) at
# module import time.


@dataclass(slots=True)
class CircularRecord:
    id: UUID
    source: str
    circular_id: str
    source_item_key: str
    full_reference: str
    department: str
    title: str
    issue_date: date
    effective_date: date | None
    url: str
    pdf_url: str
    content_hash: str | None
    status: str
    error_message: str | None
    detected_at: datetime
    created_at: datetime
    updated_at: datetime
    es_indexed_at: datetime | None = None
    es_chunk_count: int | None = None
    es_index_name: str | None = None
    applicable_to_nse: bool = False
    is_active: bool = True
    signatory: str | None = None


@dataclass(frozen=True)
class CircularTarget:
    id: UUID
    circular_id: str


class CircularRepository:

    def __init__(self, db_pool: Any) -> None:
        if db_pool is None:
            raise ValueError("CircularRepository requires db_pool")
        self.logger = __import__("logging").getLogger(__name__)
        self.db_pool = db_pool

    def upsert_circular(self, circular: Any) -> tuple[UUID, bool, list[str]]:
        """Insert or update a circular, then populate circular_persona_matches.

        All three steps (insert/update circular, wipe matches, re-insert matches)
        happen in a single transaction. Either all succeed or all roll back.

        Returns (record_id, created, matched_persona_slugs).
        """
        self.logger.debug(
            "upsert_circular source=%s circular_id=%s title=%r",
            getattr(circular, "source", None),
            getattr(circular, "circular_id", None),
            getattr(circular, "title", None),
        )
        source = circular.source
        circular_id = circular.circular_id
        source_item_key = circular.source_item_key
        full_reference = circular.full_reference
        department = circular.department
        title = circular.title
        issue_date = circular.issue_date
        url = getattr(circular, "url", "") or ""
        pdf_url = getattr(circular, "pdf_url", "") or ""
        content_hash = getattr(circular, "content_hash", None)
        applicable_to_nse = getattr(circular, "applicable_to_nse", False)
        is_active = getattr(circular, "is_active", True)
        detected_at = getattr(circular, "detected_at", None) or datetime.now(timezone.utc)

        with self.db_pool.acquire() as conn:
            with conn.transaction():
                cursor = conn.cursor()
                source_upper = source.upper()
                circular_id_upper = circular_id.upper()

                cursor.execute(
                    "SELECT id FROM circulars WHERE source = %s AND source_item_key = %s",
                    (source_upper, source_item_key),
                )
                existing = cursor.fetchone()

                if existing:
                    cursor.execute(
                        """
                        UPDATE circulars
                        SET circular_id      = %s,
                            source_item_key  = %s,
                            full_reference    = %s,
                            department       = %s,
                            title             = %s,
                            issue_date        = %s,
                            url               = %s,
                            pdf_url           = %s,
                            content_hash      = %s,
                            status            = %s,
                            detected_at       = %s,
                            is_active         = %s,
                            updated_at        = NOW()
                        WHERE id = %s
                        """,
                        (
                            circular_id_upper,
                            source_item_key,
                            full_reference,
                            department,
                            title,
                            issue_date,
                            url,
                            pdf_url,
                            content_hash,
                            "DISCOVERED",
                            detected_at,
                            is_active,
                            existing[0],
                        ),
                    )
                    record_id = existing[0]
                    self.logger.debug(
                        "Circular upserted (update) source=%s circular_id=%s",
                        source_upper, circular_id_upper,
                    )
                else:
                    cursor.execute(
                        """
                        INSERT INTO circulars (
                            source,
                            circular_id,
                            source_item_key,
                            full_reference,
                            department,
                            title,
                            issue_date,
                            url,
                            pdf_url,
                            content_hash,
                            status,
                            detected_at,
                            applicable_to_nse,
                            is_active
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        RETURNING id
                        """,
                        (
                            source_upper,
                            circular_id_upper,
                            source_item_key,
                            full_reference,
                            department,
                            title,
                            issue_date,
                            url,
                            pdf_url,
                            content_hash,
                            "DISCOVERED",
                            detected_at,
                            applicable_to_nse,
                            is_active,
                        ),
                    )
                    record_id = cursor.fetchone()[0]
                    self.logger.debug(
                        "Circular upserted (insert) source=%s circular_id=%s",
                        source_upper, circular_id_upper,
                    )

                # Populate persona matches - wipe + re-insert based on current
                # classifier output. Idempotent: re-running with the same circular
                # produces the same matches.
                from app.services.circular_classifier import CircularRef, classify
                ref = CircularRef(
                    source=source,
                    department=department,
                )
                matched_slugs = classify(ref)

                cursor.execute(
                    "DELETE FROM circular_persona_matches WHERE circular_id = %s",
                    (str(record_id),),
                )
                for slug in matched_slugs:
                    cursor.execute(
                        """
                        INSERT INTO circular_persona_matches
                            (circular_id, persona_slug)
                        VALUES (%s, %s)
                        ON CONFLICT DO NOTHING
                        """,
                        (str(record_id), slug),
                    )

                self.logger.debug(
                    "Persona matches for circular_id=%s: %s",
                    str(record_id), matched_slugs,
                )

                return record_id, existing is None, matched_slugs

    def get_record(self, source: str, source_item_key: str) -> CircularRecord | None:
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT id, source, circular_id, source_item_key, full_reference,
                       department, title, issue_date, effective_date, url, pdf_url,
                       content_hash, status, error_message, detected_at,
                       created_at, updated_at, es_indexed_at, es_chunk_count,
                       es_index_name, applicable_to_nse, is_active
                FROM circulars
                WHERE source = %s AND source_item_key = %s
                """,
                (source.upper(), source_item_key),
            )
            return self._row_to_record(cursor.fetchone())

    def get_record_by_id(self, record_id: UUID) -> CircularRecord | None:
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT id, source, circular_id, source_item_key, full_reference,
                       department, title, issue_date, effective_date, url, pdf_url,
                       content_hash, status, error_message, detected_at,
                       created_at, updated_at, es_indexed_at, es_chunk_count,
                       es_index_name, applicable_to_nse, is_active
                FROM circulars
                WHERE id = %s
                """,
                (str(record_id),),
            )
            return self._row_to_record(cursor.fetchone())

    def get_records_by_ids(self, record_ids: list[UUID]) -> list[CircularRecord]:
        """Batch fetch circulars by id. Empty input returns empty list."""
        if not record_ids:
            return []
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT id, source, circular_id, source_item_key, full_reference,
                       department, title, issue_date, effective_date, url, pdf_url,
                       content_hash, status, error_message, detected_at,
                       created_at, updated_at, es_indexed_at, es_chunk_count,
                       es_index_name, applicable_to_nse, is_active
                FROM circulars
                WHERE id = ANY(%s::uuid[])
                """,
                ([str(rid) for rid in record_ids],),
            )
            rows = cursor.fetchall()
        return [r for row in rows if (r := self._row_to_record(row))]

    def get_record_by_circular_id(self, circular_id: str, source: str | None = None) -> CircularRecord | None:
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            if source:
                cursor.execute(
                    """
                    SELECT id, source, circular_id, source_item_key, full_reference,
                           department, title, issue_date, effective_date, url, pdf_url,
                           content_hash, status, error_message, detected_at,
                           created_at, updated_at, es_indexed_at, es_chunk_count,
                           es_index_name, applicable_to_nse, is_active
                    FROM circulars
                    WHERE circular_id = %s AND source = %s
                    ORDER BY issue_date DESC, updated_at DESC, created_at DESC
                    LIMIT 1
                    """,
                    (circular_id.upper(), source.upper()),
                )
            else:
                cursor.execute(
                    """
                    SELECT id, source, circular_id, source_item_key, full_reference,
                           department, title, issue_date, effective_date, url, pdf_url,
                           content_hash, status, error_message, detected_at,
                           created_at, updated_at, es_indexed_at, es_chunk_count,
                           es_index_name, applicable_to_nse ,is_active
                    FROM circulars
                    WHERE circular_id = %s
                    ORDER BY issue_date DESC, updated_at DESC, created_at DESC
                    LIMIT 1
                    """,
                    (circular_id.upper(),),
                )
            return self._row_to_record(cursor.fetchone())

    def get_record_by_full_reference(self, reference: str) -> CircularRecord | None:
        select_record = """
            SELECT id, source, circular_id, source_item_key, full_reference,
                   department, title, issue_date, effective_date, url, pdf_url,
                   content_hash, status, error_message, detected_at,
                   created_at, updated_at, es_indexed_at, es_chunk_count,
                   es_index_name, applicable_to_nse, is_active
            FROM circulars
        """
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(select_record + " WHERE UPPER(full_reference) = %s LIMIT 1", (reference.upper(),))
            row = cursor.fetchone()
            if row is None and re.match(r"(?:HO|SEBI|CIR)\s*/", reference, re.I):
                # Ingested SEBI references retain spaces printed around slash separators.
                compact = re.sub(r"\s*/\s*", "/", reference).upper()
                cursor.execute(
                    select_record + """
                    WHERE source IN ('SEBI', 'SEBI_MASTER')
                      AND regexp_replace(upper(full_reference), '[[:space:]]*/[[:space:]]*', '/', 'g') = %s
                    ORDER BY is_active DESC NULLS LAST, id
                    LIMIT 1
                    """,
                    (compact,),
                )
                row = cursor.fetchone()
            return self._row_to_record(row)

    def list_active_same_title(
        self, source: str, title: str
    ) -> list[CircularRecord]:
        """Active (is_active=TRUE) circulars in `source` whose title equals
        `title` exactly. Used by the orchestrator supersession gate.

        Match is exact-string (no normalization) so callers can rely on
        identical payloads collapsing useful when SEBI keeps the title
        string stable across editions.
        """
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT id, source, circular_id, source_item_key, full_reference,
                       department, title, issue_date, effective_date, url, pdf_url,
                       content_hash, status, error_message, detected_at,
                       created_at, updated_at, es_indexed_at, es_chunk_count,
                       es_index_name, applicable_to_nse, is_active
                FROM circulars
                WHERE source = %s AND is_active = TRUE AND title = %s
                """,
                (source.upper(), title),
            )
            rows = cursor.fetchall()
        return [r for r in (self._row_to_record(row) for row in rows) if r]



    LOOKUP_FIELDS = ("circular_id", "title", "full_reference")
    # Index in the SELECT list: id=0, circular_id=1, title=2, full_reference=3
    _LOOKUP_COL_IDX = {"circular_id": 1, "title": 2, "full_reference": 3}

    def lookup(
        self,
        query: str,
        field: str,
        limit: int = 50,
        sources: list[ExchangeSource] | None = None,
        from_date: date | None = None,
        to_date: date | None = None,
        applicable_to_nse: bool | None = None,
        department: str | None = None,
    ) -> list[dict[str, Any]]:
        """ILIKE substring lookup on a single column.

        `field` must be one of LOOKUP_FIELDS. Only rows with status='FETCHED'
        and is_active are considered. The remaining arguments are optional
        narrowing filters; omit one to leave that constraint off, in which
        case the emitted SQL is identical to an unfiltered lookup.

        The returned dict tags the column that matched (always `field`) and
        the matched value.
        """
        if field not in self.LOOKUP_FIELDS:
            raise ValueError(
                f"Invalid field {field!r}. Must be one of {self.LOOKUP_FIELDS}."
            )

        pattern = f"%{query}%"
        col_idx = self._LOOKUP_COL_IDX[field]

        where: list[str] = []
        args: list[Any] = []

        if sources:
            where.append("c.source = ANY(%s)")
            args.append(sources)

        if from_date:
            where.append("c.issue_date >= %s")
            args.append(from_date)

        if to_date:
            where.append("c.issue_date <= %s")
            args.append(to_date)

        if applicable_to_nse is not None:
            where.append("c.applicable_to_nse = %s")
            args.append(applicable_to_nse)

        if department:
            where.append("c.department = %s")
            args.append(department.strip())

        where_extra = f" AND {' AND '.join(where)}" if where else ""

        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                f"""
                SELECT id, circular_id, title, full_reference
                FROM circulars c
                WHERE status = 'FETCHED'
                AND is_active = TRUE
                AND {field} ILIKE %s
                {where_extra}
                ORDER BY issue_date DESC, id DESC
                LIMIT %s
                """,
                (pattern, *args, limit),
            )
            rows = cursor.fetchall()

        return [
            {
                "id": str(row[0]),
                "matched_field": field,
                "matched_value": row[col_idx] or "",
            }
            for row in rows
        ]

    def find_regular_by_title(
        self, *, title: str, issuer: str | None, issued: date | None,
        as_of: date, exclude_id: UUID,
    ) -> list[CircularTarget]:
        """Return at most two matches so callers can detect ambiguity."""
        if not title or not any(c.isalnum() for c in title):
            return []
        filters = ["source IN ('SEBI', 'NSE')", "issue_date <= %s", "id <> %s"]
        params = [as_of, str(exclude_id)]
        if issuer:
            filters.append("source = %s")
            params.append(issuer)
        if issued:
            filters.append("issue_date = %s")
            params.append(issued)
        # Apply the same punctuation, whitespace and ampersand rules on both sides.
        key = "trim(regexp_replace(lower(replace({}, '&', ' and ')), '[^[:alnum:]]+', ' ', 'g'))"
        filters.append(key.format("title") + " = " + key.format("%s"))
        params.append(title)
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "SELECT id, circular_id FROM circulars WHERE " + " AND ".join(filters) + " LIMIT 2",
                tuple(params),
            )
            return [CircularTarget(*row) for row in cursor.fetchall()]

    def list_records(self, source: str | None = None) -> list[CircularRecord]:
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            if source:
                cursor.execute(
                    """
                    SELECT id, source, circular_id, source_item_key, full_reference,
                           department, title, issue_date, effective_date, url, pdf_url,
                           content_hash, status, error_message, detected_at,
                           created_at, updated_at, es_indexed_at, es_chunk_count,
                           es_index_name, applicable_to_nse, is_active
                    FROM circulars
                    WHERE source = %s
                    ORDER BY source, circular_id
                    """,
                    (source.upper(),),
                )
            else:
                cursor.execute(
                    """
                    SELECT id, source, circular_id, source_item_key, full_reference,
                           department, title, issue_date, effective_date, url, pdf_url,
                           content_hash, status, error_message, detected_at,
                           created_at, updated_at, es_indexed_at, es_chunk_count,
                           es_index_name, applicable_to_nse , is_active
                    FROM circulars
                    ORDER BY source, circular_id
                    """
                )
            return [r for row in cursor.fetchall() if (r := self._row_to_record(row))]

    def list_paginated(
        self,
        limit: int = 20,
        offset: int = 0,
        sources: list[ExchangeSource] | None = None,
        from_date: date | None = None,
        to_date: date | None = None,
        applicable_to_nse: bool | None = None,
        signatory: str | None = None,
        circular_nos: list[str] | None = None,
        department: str | None = None,
        active_only: bool = False,
        status: str | None = None,
    ) -> tuple[list[CircularRecord], int]:
        """Default behaviour: return every record (active + superseded) so
        callers see the full version chain. Pass `active_only=True` to hide
        superseded rows (typical for user-facing list views).

        `sources` narrows to any of the given exchanges; omit it (or pass an
        empty list) for no source constraint."""
        args: list = []
        where: list[str] = []
        idx = 1
        join_sql = ""

        if sources:
            where.append("c.source = ANY(%s)")
            args.append(sources)
            idx += 1
        if from_date:
            where.append(f"c.issue_date >= %s")
            args.append(from_date)
            idx += 1
        if to_date:
            where.append(f"c.issue_date <= %s")
            args.append(to_date)
            idx += 1
        if applicable_to_nse is not None:
            where.append(f"c.applicable_to_nse = %s")
            args.append(applicable_to_nse)
            idx += 1
        if signatory:
            join_sql = " INNER JOIN circular_signatories cs ON cs.circular_id = c.id"
            where.append(f"cs.signatory_name = ANY(%s)")
            args.append(signatory)
            idx += 1
        if circular_nos:
            where.append("c.id = ANY(%s::uuid[])")
            args.append(circular_nos)
            idx += 1
        if department:
            where.append("c.department = %s")
            args.append(department.strip())
            idx += 1
        if active_only:
            where.append("c.is_active = TRUE")
        if status:
            where.append("c.status = %s")
            args.append(status.upper())
            idx += 1

        where_sql = " AND ".join(where) if where else "1=1"

        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                f"""
                SELECT COUNT(DISTINCT c.id) FROM circulars c{join_sql} WHERE {where_sql}
                """,
                args,
            )
            count_row = cursor.fetchone()
            total = count_row[0] if count_row else 0

            cursor.execute(
                f"""
                SELECT c.id, c.source, c.circular_id, c.source_item_key, c.full_reference,
                       c.department, c.title, c.issue_date, c.effective_date, c.url, c.pdf_url,
                       c.content_hash, c.status, c.error_message, c.detected_at,
                       c.created_at, c.updated_at, c.es_indexed_at, c.es_chunk_count,
                       c.es_index_name, c.applicable_to_nse, c.is_active,
                       COALESCE(json_agg(
                           json_build_object('name', cs.signatory_name, 'designation', cs.signatory_designation)
                       ) FILTER (WHERE cs.id IS NOT NULL), '[]') AS signatories
                FROM circulars c
                LEFT JOIN circular_signatories cs ON cs.circular_id = c.id
                WHERE {where_sql}
                GROUP BY c.id
                ORDER BY c.issue_date DESC, c.created_at DESC, c.id DESC
                LIMIT %s OFFSET %s
                """,
                [*args, limit, offset],
            )
            rows = cursor.fetchall()
            records = [self._row_to_record(row) for row in rows]

        return records, total
    
    def list_for_persona(
        self,
        persona_slug: str,
        sources: list[ExchangeSource] | None = None,
        from_date: date | None = None,
        to_date: date | None = None,
        limit: int = 10,
        offset: int = 0,
    ) -> tuple[list[CircularRecord], int]:
        """Return (rows, total) for the circulars matched to one persona.

        Scoped through `circular_persona_matches`, which the classifier
        populates from `config/personas.json`. The join is
        multiplication-safe: that table's PK is (circular_id, persona_slug),
        so a circular contributes at most one row.

        Deliberately a separate method rather than another kwarg on
        `list_paginated`. That method folds a signatory-driven
        `INNER JOIN circular_signatories cs` into the same FROM that already
        left-joins that table under the same alias, so it cannot be extended
        here without dragging that collision along. This method takes no
        signatory filter and needs no second join.

        `sources` narrows to any of the given exchanges; omit it (or pass
        an empty list) for no source constraint.

        Always restricted to `is_active = TRUE AND status = 'FETCHED'` so
        superseded and failed rows stay out of user-facing list views.
        That restriction is not caller-configurable.
        """
        where_parts = [
            "c.is_active = TRUE",
            "c.status = 'FETCHED'",
        ]
        args: list = []

        if from_date is not None:
            where_parts.append("c.issue_date >= %s")
            args.append(from_date)
        if to_date is not None:
            where_parts.append("c.issue_date <= %s")
            args.append(to_date)
        if sources:
            where_parts.append("c.source = ANY(%s)")
            args.append(sources)

        persona_join = (
            "JOIN circular_persona_matches m "
            "ON m.circular_id = c.id AND m.persona_slug = %s"
        )
        where_sql = " AND ".join(where_parts)
        params: list = [persona_slug, *args]

        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                f"""
                SELECT COUNT(DISTINCT c.id)
                FROM   circulars c
                {persona_join}
                WHERE  {where_sql}
                """,
                params,
            )
            count_row = cursor.fetchone()
            total = count_row[0] if count_row else 0

            cursor.execute(
                f"""
                SELECT c.id, c.source, c.circular_id, c.source_item_key, c.full_reference,
                       c.department, c.title, c.issue_date, c.effective_date, c.url, c.pdf_url,
                       c.content_hash, c.status, c.error_message, c.detected_at,
                       c.created_at, c.updated_at, c.es_indexed_at, c.es_chunk_count,
                       c.es_index_name, c.applicable_to_nse, c.is_active,
                       COALESCE(json_agg(
                           json_build_object('name', cs.signatory_name, 'designation', cs.signatory_designation)
                       ) FILTER (WHERE cs.id IS NOT NULL), '[]') AS signatories
                FROM   circulars c
                {persona_join}
                LEFT JOIN circular_signatories cs ON cs.circular_id = c.id
                WHERE  {where_sql}
                GROUP BY c.id
                ORDER BY c.issue_date DESC, c.created_at DESC, c.id DESC
                LIMIT %s OFFSET %s
                """,
                [*params, limit, offset],
            )
            rows = cursor.fetchall()

        records = [self._row_to_record(row) for row in rows]
        return records, total

    def list_distinct_departments(self, sources: list[ExchangeSource] | None = None) -> list[str]:
        """Return sorted, distinct, non-blank department names.

        If `sources` is given, only circulars from those sources are considered.
        """
        conditions = ["department IS NOT NULL", "TRIM(department) <> ''"]
        params: list = []
        if sources:
            conditions.append("source = ANY(%s)")
            params.append(sources)

        query = f"""
            SELECT DISTINCT TRIM(department) AS name
            FROM circulars
            WHERE {" AND ".join(conditions)}
            ORDER BY name
        """

        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(query, params)
            return [row[0] for row in cursor.fetchall()]

    def _get_signatories_map(self, conn: Any, circular_ids: list[UUID]) -> dict[UUID, list]:
        """Get signatories for multiple circulars using Postgres json_agg."""
        if not circular_ids:
            return {}
        cursor = conn.cursor()
        placeholders = ",".join(["%s"] * len(circular_ids))
        cursor.execute(
            f"""
            SELECT circular_id, json_agg(json_build_object('name', signatory_name, 'designation', signatory_designation))
            FROM circular_signatories
            WHERE circular_id IN ({placeholders})
            GROUP BY circular_id
            """,
            [str(cid) for cid in circular_ids],
        )
        result = {}
        for row in cursor.fetchall():
            circ_id = row[0]
            sigs = row[1] if row[1] else []
            result[circ_id] = sigs
        return result

    def update_status(self, record_id: UUID, status: str, error_message: str | None = None) -> None:
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                UPDATE circulars
                SET status = %s, error_message = %s, updated_at = NOW()
                WHERE id = %s
                """,
                (status, error_message, str(record_id)),
            )
            conn.commit()
        self.logger.debug("Circular status updated record_id=%s status=%s", record_id, status)

    def update_applicable_to_nse(self, record_id: UUID, applicable: bool) -> None:
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            self.logger.info("inside update_applicable_to_nse record_id=%s applicable=%s", record_id, applicable)

            cursor.execute(
                """
                UPDATE circulars
                SET applicable_to_nse = %s, updated_at = NOW()
                WHERE id = %s
                """,
                (applicable, str(record_id)),
            )
            conn.commit()
        self.logger.info("Updated applicable_to_nse record_id=%s applicable=%s", record_id, applicable)


    def mark_inactive(self, record_ids: list[UUID]) -> int:
        """Flip is_active=FALSE for each id.

        Returns rowcount. Idempotent: re-running returns 0 because
        the WHERE clause re-asserts is_active=TRUE.
        """
        if not record_ids:
            return 0

        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()

            cursor.execute(
                """
                UPDATE circulars
                SET
                    is_active = FALSE,
                    updated_at = NOW()
                WHERE id = ANY(%s::uuid[])
                AND is_active = TRUE
                """,
                ([str(rid) for rid in record_ids],),
            )

            conn.commit()
            count = cursor.rowcount

        self.logger.info(
            "Marked inactive requested=%s rowcount=%s",
            len(record_ids),
            count,
        )

        return count


    def get_source_counts(self, sources: list[str] | tuple[str, ...]) -> dict[str, int]:
        if not sources:
            return {}
        normalized = [s.upper() for s in sources]
        counts = {s: 0 for s in normalized}
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            placeholders = ",".join(["%s"] * len(normalized))
            cursor.execute(
                f"SELECT source, COUNT(*) FROM circulars WHERE source IN ({placeholders}) GROUP BY source",
                normalized,
            )
            for row in cursor.fetchall():
                counts[row[0]] = row[1]
        return counts

    def exists_by_source_and_id(self, source: str, circular_id: str) -> bool:
        return self.get_record(source, circular_id) is not None

    def _row_to_record(self, row: Any) -> CircularRecord | None:
        if row is None:
            return None

        return CircularRecord(
            id=row[0],
            source=row[1],
            circular_id=row[2],
            source_item_key=row[3] or "",
            full_reference=row[4],
            department=row[5] or "",
            title=row[6],
            issue_date=row[7],
            effective_date=row[8],
            url=row[9] or "",
            pdf_url=row[10] or "",
            content_hash=row[11],
            status=row[12],
            error_message=row[13],
            detected_at=row[14],
            created_at=row[15],
            updated_at=row[16],
            es_indexed_at=row[17] if len(row) > 17 and row[17] is not None else None,
            es_chunk_count=int(row[18]) if len(row) > 18 and row[18] is not None else None,
            es_index_name=row[19] if len(row) > 19 and row[19] is not None else None,
            applicable_to_nse=bool(row[20]) if len(row) > 20 else False,
            is_active=bool(row[21]) if len(row) > 21 and row[21] is not None else True,
            # signatories is only present in list_paginated's joined query
            # (json_agg at column index 22). All other queries return rows
            # with 22 elements (0-21) so this falls through to [].
            signatory=row[22] if len(row) > 22 else [],
        )

    def clear_es_index_state(self, record_id: UUID) -> None:
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                UPDATE circulars
                SET es_indexed_at = NULL, es_chunk_count = NULL, es_index_name = NULL, updated_at = NOW()
                WHERE id = %s
                """,
                (str(record_id),),
            )
            conn.commit()
        self.logger.info("Cleared ES metadata for circular record_id=%s", record_id)

    def clear_all_es_index_state(self) -> None:
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                "UPDATE circulars SET es_indexed_at = NULL, es_chunk_count = NULL, es_index_name = NULL, updated_at = NOW()"
            )
            conn.commit()
        self.logger.info("Cleared ES metadata for all circular records")

    def list_recent_fetched_circulars_for_notification(self, hours: int = 24) -> list[CircularRecord]:
        """List circulars with status FETCHED that are eligible for notification.

        Eligibility: a summary row exists in `summaries` for this circular
        (summary is ready), OR the circular was fetched more than
        `summary_grace_period_hours` ago (send without summary). The grace
        period prevents a slow summarizer from blocking delivery forever.
        """
        from config import Config  # local import to avoid circular at module load
        grace_hours = getattr(Config, "SUMMARY_GRACE_PERIOD_HOURS", 10)

        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT id, source, circular_id, source_item_key, full_reference,
                       department, title, issue_date, effective_date, url, pdf_url,
                       content_hash, status, error_message, detected_at,
                       created_at, updated_at, es_indexed_at, es_chunk_count,
                       es_index_name, applicable_to_nse , is_active
                FROM circulars c
                WHERE status = 'FETCHED'
                  AND issue_date >= CURRENT_DATE - MAKE_INTERVAL(hours => %s)
                  AND (
                    EXISTS (
                      SELECT 1 FROM summaries s WHERE s.circular_id = c.id
                    )
                    OR c.created_at <= NOW() - MAKE_INTERVAL(hours => %s)
                  )
                ORDER BY issue_date ASC, created_at ASC, id ASC
                """,
                (hours, grace_hours),
            )
            return [r for row in cursor.fetchall() if (r := self._row_to_record(row))]

    def list_pending_es_records(self, limit: int = 100) -> list[CircularRecord]:
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT id, source, circular_id, source_item_key, full_reference,
                       department, title, issue_date, effective_date, url, pdf_url,
                       content_hash, status, error_message, detected_at,
                       created_at, updated_at, es_indexed_at, es_chunk_count,
                       es_index_name, applicable_to_nse, is_active
                FROM circulars
                WHERE status = 'FETCHED' AND es_indexed_at IS NULL AND is_active = TRUE
                ORDER BY issue_date ASC, created_at ASC, id ASC
                LIMIT %s
                """,
                (limit,),
            )
            return [r for row in cursor.fetchall() if (r := self._row_to_record(row))]

    def filter_indexed_ids(self, record_ids: list[str]) -> set[str]:
        """Ids whose ES indexing finished (es_indexed_at set). Empty input → empty set."""
        if not record_ids:
            return set()
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT id FROM circulars
                WHERE id = ANY(%s::uuid[]) AND es_indexed_at IS NOT NULL
                """,
                (record_ids,),
            )
            return {str(row[0]) for row in cursor.fetchall()}

    def mark_es_indexed(self, record_id: UUID, chunk_count: int, index_name: str) -> None:
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                UPDATE circulars
                SET es_indexed_at = NOW(), es_chunk_count = %s,
                    es_index_name = %s, updated_at = NOW()
                WHERE id = %s
                """,
                (chunk_count, index_name, str(record_id)),
            )
            conn.commit()
        self.logger.info("Circular ES metadata updated record_id=%s chunk_count=%s index_name=%s", record_id, chunk_count, index_name)
