from typing import Any

from ingestion.indexer.dto import SearchHit


def search_hit_to_dict(hit: SearchHit) -> dict[str, Any]:
    doc = hit.document
    return {
        "id": doc.circular_db_id,
        "score": hit.score,
        "chunkId": doc.chunk_id,
        "circularId": doc.circular_id,
        "fullReference": doc.full_reference,
        "department": doc.department,
        "source": doc.source,
        "title": doc.title,
        "issueDate": doc.issue_date.isoformat(),
        "url": doc.url,
        "chunkIndex": doc.chunk_index,
        "highlights": hit.highlights,
        "applicableToNse": doc.applicable_to_nse,
    }
