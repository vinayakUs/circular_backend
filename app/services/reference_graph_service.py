"""Build cycle-safe graphs of circular references in both directions."""
from __future__ import annotations

from datetime import date
from typing import Any
from uuid import UUID

from ingestion.repository.circular_reference_repository import CircularReferenceRepository
from ingestion.repository.circular_repository import CircularRepository


class ReferenceGraphService:

    def __init__(self, db_pool: Any) -> None:
        self.circular_repo = CircularRepository(db_pool=db_pool)
        self.reference_repo = CircularReferenceRepository(db_pool=db_pool)
        self.logger = __import__("logging").getLogger(__name__)

    def get_reference_graph(self, root_id: UUID) -> dict | None:
        """Build the full reachable graph for `root_id`. Returns None if missing."""
        root = self.circular_repo.get_record_by_id(root_id)
        if root is None:
            return None

        visited_ids, unresolved_edges, max_depth, cycles_truncated = \
            self.reference_repo.get_neighborhood(root_id)

        records = self.circular_repo.get_records_by_ids(visited_ids)
        by_id: dict[UUID, Any] = {r.id: r for r in records}

        depth_map = self._build_depth_map(root_id, visited_ids)
        root_id_str = str(root_id)

        nodes: list[dict] = []
        for record in records:
            nodes.append({
                "id": str(record.id),
                "label": record.full_reference or record.circular_id,
                "title": record.title,
                "exchange": record.source,
                "department": record.department,
                "issue_date": record.issue_date.isoformat() if record.issue_date else None,
                "depth": depth_map.get(record.id, 0),
                # Compare strings to be type-safe across UUID/str edge cases.
                "is_root": str(record.id) == root_id_str,
                "unresolved": False,
            })

        # Group unresolved references by circular number and keep the 100 most cited.
        stub_depths: dict[str, int] = {}
        stub_counts: dict[str, int] = {}
        for stub in unresolved_edges:
            label = stub["target_circular_number"]
            depth = self._infer_stub_depth(stub["source_circular_id"], depth_map)
            if label not in stub_depths or depth < stub_depths[label]:
                stub_depths[label] = depth
            stub_counts[label] = stub_counts.get(label, 0) + 1

        ranked_stubs = sorted(stub_counts.items(), key=lambda kv: kv[1], reverse=True)[:100]
        for label, _count in ranked_stubs:
            nodes.append({
                "id": None,
                "label": label,
                "title": None,
                "exchange": None,
                "department": None,
                "issue_date": None,
                "depth": stub_depths[label],
                "is_root": False,
                "unresolved": True,
            })

        resolved_edges = self.reference_repo.get_edges_for_visited(visited_ids)
        links: list[dict] = [
            {
                "source": str(e["source_circular_id"]),
                "target": str(e["target_circular_id"]),
                "label": e["relationship_type"],
            }
            for e in resolved_edges
        ]
        # Include unresolved links only for the retained nodes.
        kept_stub_labels = {label for label, _ in ranked_stubs}
        for ue in unresolved_edges:
            if ue["target_circular_number"] not in kept_stub_labels:
                continue
            links.append({
                "source": str(ue["source_circular_id"]),
                "target": None,
                "target_label": ue["target_circular_number"],
                "label": ue["relationship_type"],
            })

        # Include unresolved nodes when sizing the graph for the UI.
        observed_max_depth = max(
            [max_depth]
            + [n["depth"] for n in nodes],
            default=0,
        )
        return {
            "root": self._serialize_root(root),
            "nodes": nodes,
            "links": links,
            "stats": {
                "total_nodes": len(nodes),
                "total_links": len(links),
                "resolved_nodes": len(records),
                "unresolved_nodes": len(ranked_stubs),
                "unresolved_edges_total": len(unresolved_edges),
                "max_depth": observed_max_depth,
                "cycles_truncated": cycles_truncated,
            },
        }

    def _build_depth_map(
        self, root_id: UUID, visited_ids: list[UUID],
    ) -> dict[UUID, int]:
        """Use the shorter of the incoming and outgoing breadth-first paths from the root."""
        edges = self.reference_repo.get_edges_for_visited(visited_ids)

        fwd_adj: dict[UUID, set[UUID]] = {}
        bwd_adj: dict[UUID, set[UUID]] = {}
        for e in edges:
            fwd_adj.setdefault(e["source_circular_id"], set()).add(e["target_circular_id"])
            bwd_adj.setdefault(e["target_circular_id"], set()).add(e["source_circular_id"])

        def bfs(adj: dict[UUID, set[UUID]], start: UUID) -> dict[UUID, int]:
            depth = {start: 0}
            frontier = [start]
            while frontier:
                next_frontier: list[UUID] = []
                for node in frontier:
                    for neighbor in adj.get(node, ()):
                        if neighbor not in depth:
                            depth[neighbor] = depth[node] + 1
                            next_frontier.append(neighbor)
                frontier = next_frontier
            return depth

        fwd_depth = bfs(fwd_adj, root_id)
        bwd_depth = bfs(bwd_adj, root_id)

        depth: dict[UUID, int] = {}
        for vid in visited_ids:
            d = min(fwd_depth.get(vid, 10**9), bwd_depth.get(vid, 10**9))
            depth[vid] = d if d < 10**9 else 0
        return depth

    def _infer_stub_depth(
        self, source_id: UUID, depth_map: dict[UUID, int],
    ) -> int:
        """Place the unresolved node one level beyond its source, whose depth defaults to zero."""
        return depth_map.get(source_id, 0) + 1

    def _serialize_root(self, record: Any) -> dict:
        return {
            "id": str(record.id),
            "circular_id": record.circular_id,
            "title": record.title,
            "source": record.source,
            "department": record.department,
            "issue_date": record.issue_date.isoformat() if isinstance(record.issue_date, date) else None,
        }
