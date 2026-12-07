from uuid import UUID

from ingestion.repository.circular_reference_repository import (
    CircularReferenceRepository,
)


class CircularGraphService:
    def __init__(self, db_pool):
        self.reference_repo = CircularReferenceRepository(db_pool)

    def get_reference_levels(
        self,
        record_id: UUID,
        direction: str,
        depth: int,
    ) -> dict | None:
        graph = self.reference_repo.fetch_reference_graph(
            root_id=record_id,
            direction=direction,
            depth=depth,
        )

        if graph is None:
            return None

        return {
            "root_id": str(record_id),
            "direction": direction,
            "depth_requested": depth,
            "depth_reached": graph["depth_reached"],
            "nodes": graph["nodes"],
            "edges": graph["edges"],
        }