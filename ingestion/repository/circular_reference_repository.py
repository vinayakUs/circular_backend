from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import UUID


REFERENCE_GRAPH_SQL = """
WITH RECURSIVE

-- 1. Find the circular selected in the UI.
root AS (
    SELECT c.id::text AS node_id
    FROM circulars c
    WHERE c.id = %(root_id)s::uuid
),

-- 2. Build the lookup using only full_reference.
catalog_references AS (
    SELECT
        c.id::text AS circular_uuid,
        upper(regexp_replace(
            c.full_reference, '[[:space:]]+', '', 'g'
        )) AS number_key
    FROM circulars c
),

-- 3. Normalize the number printed in each citation.
reference_rows AS (
    SELECT
        r.source_circular_id::text AS source,
        r.target_circular_id::text AS target_uuid,
        r.target_circular_number AS printed_number,
        r.relationship_type AS relationship,
        nullif(
            upper(regexp_replace(
                r.target_circular_number, '[[:space:]]+', '', 'g'
            )),
            ''
        ) AS number_key
    FROM circular_references r
),

-- 4. Use the stored UUID, a full_reference match, or an unresolved node ID.
resolved_references AS (
    SELECT
        r.source,
        coalesce(
            r.target_uuid,
            catalog.circular_uuid,
            'number:' || r.number_key
        ) AS target,
        r.printed_number,
        r.relationship,
        CASE
            WHEN r.target_uuid IS NOT NULL THEN 'uuid'
            WHEN catalog.circular_uuid IS NOT NULL THEN 'full_reference'
            ELSE 'unresolved'
        END AS matched_by
    FROM reference_rows r
    LEFT JOIN catalog_references catalog
        ON r.target_uuid IS NULL
       AND catalog.number_key = r.number_key
    WHERE r.target_uuid IS NOT NULL
       OR r.number_key IS NOT NULL
),

-- 5. Keep one edge per source, target, and relationship.
edges AS (
    SELECT DISTINCT ON (source, target, relationship)
        source,
        target,
        relationship,
        matched_by
    FROM resolved_references
    ORDER BY
        source,
        target,
        relationship,
        CASE matched_by
            WHEN 'uuid' THEN 1
            WHEN 'full_reference' THEN 2
            ELSE 3
        END
),

-- 6. Build the moves allowed by the requested direction.
directions AS (
    SELECT d.direction
    FROM (VALUES ('incoming'), ('outgoing')) AS d(direction)
    WHERE %(direction)s IN ('both', d.direction)
),

steps AS (
    SELECT DISTINCT
        d.direction,
        CASE d.direction
            WHEN 'outgoing' THEN e.source ELSE e.target
        END AS from_node,
        CASE d.direction
            WHEN 'outgoing' THEN e.target ELSE e.source
        END AS to_node
    FROM edges e
    CROSS JOIN directions d
),

-- 7. Walk from the root, following one edge per level.
--    For 'both', the incoming and outgoing walks proceed independently.
walk (node_id, direction, level) AS (
    SELECT r.node_id, d.direction, 0
    FROM root r
    CROSS JOIN directions d

    UNION

    SELECT s.to_node, w.direction, w.level + 1
    FROM walk w
    JOIN steps s
        ON s.from_node = w.node_id
       AND s.direction = w.direction
    WHERE w.level < %(depth)s
),

-- 8. Find each node's shortest distance from the root in each direction.
node_levels AS (
    SELECT
        node_id,
        min(level) FILTER (WHERE direction = 'incoming') AS incoming_level,
        min(level) FILTER (WHERE direction = 'outgoing') AS outgoing_level
    FROM walk
    GROUP BY node_id
),

-- 9. Select edges reached within the requested depth.
--    Each edge retains its original citing-to-cited orientation.
visible_edges AS (
    SELECT e.*
    FROM edges e
    WHERE EXISTS (
        SELECT 1
        FROM node_levels n
        WHERE n.node_id = e.source
          AND n.outgoing_level < %(depth)s
    )
    OR EXISTS (
        SELECT 1
        FROM node_levels n
        WHERE n.node_id = e.target
          AND n.incoming_level < %(depth)s
    )
),

-- 10. Count each visible node's direct neighbors, including those
--     beyond the requested depth.
incoming_counts AS (
    SELECT
        e.target AS node_id,
        count(DISTINCT e.source) AS total
    FROM edges e
    JOIN node_levels n ON n.node_id = e.target
    GROUP BY e.target
),

outgoing_counts AS (
    SELECT
        e.source AS node_id,
        count(DISTINCT e.target) AS total
    FROM edges e
    JOIN node_levels n ON n.node_id = e.source
    GROUP BY e.source
),

-- 11. Pick a printed number to display for each unresolved node.
stub_labels AS (
    SELECT
        target,
        min(printed_number) AS printed_number
    FROM resolved_references
    WHERE matched_by = 'unresolved'
    GROUP BY target
),

-- 12. Build the node objects for the UI.
graph_nodes AS (
    SELECT
        n.node_id,
        least(n.incoming_level, n.outgoing_level) AS level,
        jsonb_build_object(
            'id',              n.node_id,
            'circular_uuid',   c.id,
            'circular_number', coalesce(c.full_reference, stub.printed_number),
            'title',           c.title,
            'issuer',          c.source,
            'issue_date',      c.issue_date,
            'resolved',        c.id IS NOT NULL,
            'incoming_level',  n.incoming_level,
            'outgoing_level',  n.outgoing_level
        )
        || CASE WHEN %(direction)s IN ('incoming', 'both')
            THEN jsonb_build_object('incoming_count', coalesce(ic.total, 0))
            ELSE '{}'::jsonb
        END
        || CASE WHEN %(direction)s IN ('outgoing', 'both')
            THEN jsonb_build_object('outgoing_count', coalesce(oc.total, 0))
            ELSE '{}'::jsonb
        END AS node
    FROM node_levels n
    LEFT JOIN circulars c ON c.id::text = n.node_id
    LEFT JOIN stub_labels stub ON stub.target = n.node_id
    LEFT JOIN incoming_counts ic ON ic.node_id = n.node_id
    LEFT JOIN outgoing_counts oc ON oc.node_id = n.node_id
)

-- 13. Return the three columns expected by fetch_reference_graph().
--     FROM root makes a missing circular return zero rows for the 404.
SELECT
    (
        SELECT coalesce(max(greatest(incoming_level, outgoing_level)), 0)
        FROM node_levels
    ) AS depth_reached,
    coalesce((
        SELECT jsonb_agg(g.node ORDER BY g.level, g.node_id)
        FROM graph_nodes g
    ), '[]'::jsonb) AS nodes,
    coalesce((
        SELECT jsonb_agg(to_jsonb(e) ORDER BY e.source, e.target, e.relationship)
        FROM visible_edges e
    ), '[]'::jsonb) AS edges
FROM root;
"""


@dataclass(slots=True)
class CircularReference:
    """Input payload for an outgoing reference edge."""
    relationship_type: str
    target_circular_number: str
    target_circular_id: UUID | None = None


class CircularReferenceRepository:

    def __init__(self, db_pool: Any) -> None:
        if db_pool is None:
            raise ValueError("CircularReferenceRepository requires db_pool")
        self.logger = __import__("logging").getLogger(__name__)
        self.db_pool = db_pool

    def replace_references(
        self,
        source_circular_id: UUID,
        references: list[CircularReference],
        *,
        protect_master_targets: bool = False,
        protect_regular_targets: bool = False,
    ) -> int:
        """Idempotent: delete outgoing refs for `source_circular_id`, then insert new ones.

        Returns the count written. Safe to call repeatedly for the same source —
        UNIQUE INDEX uq_circular_references_edge prevents duplicates within a batch.

        DELETE + INSERT loop runs inside an explicit conn.transaction() block —
        if any INSERT fails, the entire operation (including the DELETE)
        rolls back (M9 defense-in-depth fix).
        """
        with self.db_pool.acquire() as conn:
            with conn.transaction():
                cursor = conn.cursor()
                # Serialize replacements for a source, including the unresolved citation checks.
                cursor.execute("SELECT id FROM circulars WHERE id = %s FOR NO KEY UPDATE",
                               (str(source_circular_id),))
                for kind, protect, sources in (
                    ("master", protect_master_targets, ["SEBI_MASTER"]),
                    ("regular", protect_regular_targets, ["SEBI", "NSE"]),
                ):
                    if not protect:
                        continue
                    cursor.execute(
                        """
                        SELECT DISTINCT r.target_circular_id
                        FROM circular_references r
                        JOIN circulars c ON c.id = r.target_circular_id
                        WHERE r.source_circular_id = %s AND c.source = ANY(%s)
                        """,
                        (str(source_circular_id), sources),
                    )
                    previous = {str(row[0]) for row in cursor.fetchall()}
                    resolved = {str(ref.target_circular_id) for ref in references}
                    if previous - resolved:
                        raise RuntimeError(
                            f"Unresolved {kind} citation could remove an existing {kind} link; "
                            "review the reference preview before replacement"
                        )
                cursor.execute(
                    "DELETE FROM circular_references WHERE source_circular_id = %s",
                    (str(source_circular_id),),
                )
                for ref in references:
                    cursor.execute(
                        """
                        INSERT INTO circular_references (
                            source_circular_id, target_circular_id,
                            target_circular_number, relationship_type
                        )
                        VALUES (%s, %s, %s, %s)
                        """,
                        (
                            str(source_circular_id),
                            str(ref.target_circular_id) if ref.target_circular_id else None,
                            ref.target_circular_number,
                            ref.relationship_type,
                        ),
                    )
        self.logger.info(
            "Replaced references source_circular_id=%s count=%s",
            source_circular_id, len(references),
        )
        return len(references)

    def fetch_reference_graph(self, *, root_id, direction: str, depth: int):

        params = {
            "root_id": str(root_id),
            "direction": direction,
            "depth": depth,
        }

        with self.db_pool.acquire() as conn, conn.transaction():
            with conn.cursor() as cursor:
                cursor.execute(REFERENCE_GRAPH_SQL, params)
                row = cursor.fetchone()

        if row is None:
            return None
        depth_reached, nodes, edges = row
        return {
            "depth_reached": depth_reached,
            "nodes": nodes,
            "edges": edges,
        }

