from datetime import date
from typing import Any
from uuid import UUID

from ingestion.repository import ExpertMappingRepository


class ExpertService:
    def __init__(self, db_pool):
        self.repository = ExpertMappingRepository(db_pool=db_pool)

    def get_experts_by_department(
        self,
        department_id: UUID | None,
        source: str | None,
        status: str | None,
        from_date: date | None,
        to_date: date | None,
        full_circular_no: str | None,
        page: int,
        page_size: int,
    ) -> dict[str, Any]:
        offset = (page - 1) * page_size
        experts, total = self.repository.get_experts_by_department(
            department_id=department_id,
            source=source,
            status=status,
            from_date=from_date,
            to_date=to_date,
            full_circular_no=full_circular_no,
            limit=page_size,
            offset=offset,
        )
        total_pages = (total + page_size - 1) // page_size if total > 0 else 0
        return {
            "items": experts,
            "total": total,
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
        }

    def update_expert_status(self, expert_id: UUID, status: str) -> bool:
        """Update the status of an expert."""
        return self.repository.update_expert_status(expert_id, status)

    def get_experts_for_circular(self, circular_id: UUID) -> list[dict]:
        """Get all experts for a specific circular."""
        return self.repository.get_expert_mappings_for_circular(circular_id)


    def add_expert(
        self,
        circular_id: UUID,
        title: str,
        text: str,
        dept_ids: list[UUID],
        highlights: list[dict],
        created_by_user_id: UUID | None = None,
        created_by_dep_id: UUID | None = None
        ) -> UUID:
        """Insert one expert + its department mappings. Returns the new expert id."""

        if not dept_ids:
            raise ValueError("dept_ids is required")
        with self.repository.acquire() as conn:
            with conn.transaction():
                new_id = self.repository.save_expert_mapping(
                    circular_id=circular_id,
                    title=title,
                    text=text,
                    highlights=highlights,
                    created_by_user_id=created_by_user_id,
                    created_by_dep_id=created_by_dep_id,
                    conn=conn,
                )
                self.repository.save_expert_departments_mapping(new_id, dept_ids, conn=conn)
        return new_id

    def update_expert(
        self,
        expert_id: UUID,
        title: str,
        text: str,
        highlights: list[dict],
    ) -> bool:
        """Update one expert's content fields. Returns False if not found."""
        return self.repository.update_expert_mapping(
            row_id=expert_id,
            title=title,
            text=text,
            highlights=highlights,
        )

    def delete_expert(self, expert_id: UUID) -> bool:
        """Hard-delete one expert. CASCADE wipes dept mappings. Returns False if not found."""
        return self.repository.delete_expert_mapping(expert_id)

    def set_expert_departments(self, expert_id: UUID, dept_ids: list[UUID]) -> bool:
        """Replace the dept mapping for one expert. Returns False if expert not found."""
        with self.repository.acquire() as conn:
            with conn.transaction():
                # Verify expert exists; bail if not
                existing = self.repository.get_existing_expert_ids([expert_id])
                if not existing:
                    return False
                self.repository.delete_expert_departments_mapping(expert_id, conn=conn)
                self.repository.save_expert_departments_mapping(expert_id, dept_ids, conn=conn)
        return True
