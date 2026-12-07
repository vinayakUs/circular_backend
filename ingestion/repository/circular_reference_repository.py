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

-- 2. Build a lookup from normalized full_reference to circular UUID.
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

-- 4. Resolve the target using its stored UUID or full_reference.
--    If it remains unresolved, give it a number-based node ID.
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

-- 6. Select the requested directions and build the moves for each one.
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

-- 7. Start at the root at level 0 and follow one edge per level.
--    With 'both', incoming and outgoing walks proceed independently.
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

-- 8. Find the nearest level at which each node appears in each direction.
node_levels AS (
    SELECT
        node_id,
        min(level) FILTER (WHERE direction = 'incoming') AS incoming_level,
        min(level) FILTER (WHERE direction = 'outgoing') AS outgoing_level
    FROM walk
    GROUP BY node_id
),

-- 9. Select edges followed within the requested depth.
--    The response always displays each edge as citing → cited.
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

-- 10. Count all direct neighbors of each visible node.
incoming_counts AS (
    SELECT e.target AS node_id, count(DISTINCT e.source) AS total
    FROM edges e
    JOIN node_levels n ON n.node_id = e.target
    GROUP BY e.target
),

outgoing_counts AS (
    SELECT e.source AS node_id, count(DISTINCT e.target) AS total
    FROM edges e
    JOIN node_levels n ON n.node_id = e.source
    GROUP BY e.source
),

-- 11. Get a printed number to display for each unresolved node.
stub_labels AS (
    SELECT target, min(printed_number) AS printed_number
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

SELECT jsonb_build_object(
    'root', r.node_id,
    'nodes', coalesce((
        SELECT jsonb_agg(g.node ORDER BY g.level, g.node_id)
        FROM graph_nodes g
    ), '[]'::jsonb),
    'edges', coalesce((
        SELECT jsonb_agg(
            jsonb_build_object(
                'source',       e.source,
                'target',       e.target,
                'relationship', e.relationship,
                'matched_by',   e.matched_by
            )
            ORDER BY e.source, e.target, e.relationship
        )
        FROM visible_edges e
    ), '[]'::jsonb)
) AS graph
FROM root r;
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

    # ─────────────────────────────────────────────────────────────────────────
    # GRAPH TRAVERSAL
    # ─────────────────────────────────────────────────────────────────────────

    # Hard cap on BFS depth as a safety net against runaway recursion in dense graphs.
    _MAX_GRAPH_DEPTH = 3
 
    def get_neighborhood(
        self, root_id: UUID,
    ) -> tuple[list[UUID], list[dict], int, int]:
        """Walk the graph from `root_id` to its CLOSED neighborhood
        (outgoing + incoming edges, alternating until closure), returning
        (visited_node_ids, unresolved_edges, max_depth, cycles_truncated).

        Uses a single recursive CTE that fans out both directions in each
        step, so the visited set is invariant under choice of root within
        a connected component. The cycle guard is an inline `path` array
        column (Postgres forbids subqueries against the recursive CTE
        itself). Depth is bounded by `_MAX_GRAPH_DEPTH` as a safety net;
        if that cap fires while edges remain, cycles_truncated > 0.

        - visited_node_ids: every UUID reachable via resolved edges (FK
          non-null) from `root_id`. The root itself is included.
        - unresolved_edges: list of dicts with keys
          `source_circular_id`, `target_circular_number`, `relationship_type`
          for edges whose target FK is NULL (referenced circular not in our DB).
          `source_circular_id` is guaranteed to be in `visited_node_ids`.
        - max_depth: the maximum depth observed across the closure.
        - cycles_truncated: 1 if the depth cap truncated an in-progress
          expansion (i.e. a real cycle was broken off), else 0.
        """
        visited_ids: set[UUID] = {root_id}
        unresolved_edges: list[dict] = []
        max_depth = 0
        cycles_truncated = 0

        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()

            # ── Iterative bidirectional closure
            # Postgres recursive CTEs allow only ONE FROM-walk reference per
            # recursive arm, so we can't fold forward + backward expansion
            # into a single CTE. Instead we iterate in Python: each iteration
            # runs two single-direction CTEs (forward + backward) seeded by
            # the current frontier, unions the new nodes, and stops when
            # the frontier is empty (closure reached) or `_MAX_GRAPH_DEPTH`
            # is hit (cycle truncated).
            frontier: set[UUID] = {root_id}
            depth_cap_hit = False
            for _ in range(self._MAX_GRAPH_DEPTH):
                if not frontier:
                    break
                frontier_strs = [str(uid) for uid in frontier]
                # psycopg2's set adapter doesn't exist — always pass
                # already-visited as a list of strings for the ANY() guard.
                visited_strs = [str(uid) for uid in visited_ids]

                # Forward: each frontier node's outgoing resolved targets
                cursor.execute(
                    """
                    WITH RECURSIVE fwd AS (
                        SELECT unnest(%s::uuid[]) AS id,
                               0                 AS depth
                      UNION ALL
                        SELECT cr.target_circular_id, fwd.depth + 1
                        FROM   fwd
                        JOIN   circular_references cr ON cr.source_circular_id = fwd.id
                        WHERE  fwd.depth = 0
                          AND  cr.target_circular_id IS NOT NULL
                          AND  NOT (cr.target_circular_id = ANY(%s::uuid[]))
                    )
                    SELECT DISTINCT id FROM fwd WHERE depth > 0
                    """,
                    (frontier_strs, visited_strs),
                )
                fwd_new = {row[0] for row in cursor.fetchall()}

                # Backward: each frontier node's incoming sources
                cursor.execute(
                    """
                    WITH RECURSIVE bwd AS (
                        SELECT unnest(%s::uuid[]) AS id,
                               0                 AS depth
                      UNION ALL
                        SELECT cr.source_circular_id, bwd.depth + 1
                        FROM   bwd
                        JOIN   circular_references cr ON cr.target_circular_id = bwd.id
                        WHERE  bwd.depth = 0
                          AND  NOT (cr.source_circular_id = ANY(%s::uuid[]))
                    )
                    SELECT DISTINCT id FROM bwd WHERE depth > 0
                    """,
                    (frontier_strs, visited_strs),
                )
                bwd_new = {row[0] for row in cursor.fetchall()}

                new_nodes = (fwd_new | bwd_new) - visited_ids
                if not new_nodes:
                    break
                visited_ids |= new_nodes
                frontier = new_nodes
                max_depth += 1
            else:
                # Loop exhausted without `break` — depth cap was reached
                # while the frontier still had work, indicating a real cycle
                # was broken off.
                if frontier:
                    depth_cap_hit = True
            cycles_truncated = 1 if depth_cap_hit else 0

            # ── Unresolved edges (target FK is NULL) from any visited source
            if visited_ids:
                visited_strs = [str(uid) for uid in visited_ids]
                cursor.execute(
                    """
                    SELECT source_circular_id, target_circular_number, relationship_type
                    FROM   circular_references
                    WHERE  source_circular_id = ANY(%s::uuid[])
                      AND  target_circular_id IS NULL
                    """,
                    (visited_strs,),
                )
                for src_id, target_num, rel_type in cursor.fetchall():
                    unresolved_edges.append({
                        "source_circular_id": src_id,
                        "target_circular_number": target_num,
                        "relationship_type": rel_type,
                    })

        return list(visited_ids), unresolved_edges, max_depth, cycles_truncated

    def get_edges_for_visited(
        self, visited_ids: list[UUID],
    ) -> list[dict]:
        """Return all resolved edges where BOTH endpoints are in `visited_ids`.

        Each dict has keys: `source_circular_id`, `target_circular_id`,
        `relationship_type`. Unresolved edges (target FK NULL) are NOT included
        here — those come from `get_neighborhood()`'s unresolved_edges list.
        """
        if not visited_ids:
            return []
        visited_strs = [str(uid) for uid in visited_ids]
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            cursor.execute(
                """
                SELECT source_circular_id, target_circular_id, relationship_type
                FROM   circular_references
                WHERE  source_circular_id = ANY(%s::uuid[])
                  AND  target_circular_id = ANY(%s::uuid[])
                """,
                (visited_strs, visited_strs),
            )
            edges = [
                {
                    "source_circular_id": src,
                    "target_circular_id": tgt,
                    "relationship_type": rel,
                }
                for src, tgt, rel in cursor.fetchall()
            ]
        return edges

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

