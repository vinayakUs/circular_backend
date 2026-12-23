from unittest.mock import Mock

import pytest
from flask import Flask

from app.routes import circulars
from ingestion.indexer.es_client import ElasticsearchClient


@pytest.fixture
def search(monkeypatch):
    client = Mock()
    es = ElasticsearchClient(url="", index_name="chunks", client=client)
    monkeypatch.setattr(circulars, "get_es_client", lambda: es)
    monkeypatch.setattr(circulars, "get_postgres_client", lambda: pytest.fail("Search queried PostgreSQL"))
    app = Flask(__name__)
    app.testing = True
    circulars.register_routes(app, rag_generator=None)
    return app.test_client(), client


def test_unique_pages_and_indexed_filters(search):
    api, client = search
    client.open_point_in_time.return_value = {"id": "snapshot"}
    client.search.side_effect = [
        {
            "hits": {"hits": [{
                "_source": {"circular_db_id": "A", "title": "Margin collection"},
                "_score": 5,
                "matched_queries": ["title"],
                "highlight": {"title": ["<mark>Margin collection</mark>"]},
            }]},
            "aggregations": {"ids": {"buckets": [{"doc_count": 4}] * 1000, "after_key": {"id": "Z"}}},
            "pit_id": "new",
        },
        {"aggregations": {"ids": {"buckets": [{"doc_count": 2}]}}},
    ]
    response = api.get("/api/circulars?search=margin+collection&search_scope=title&match_mode=phrase"
                       "&source=SEBI&applicable_to_nse=false&limit=1&offset=1")
    assert response.status_code == 200
    assert response.json["pagination"] == dict(limit=1, offset=1, total=1001, hasNext=True, hasPrev=True)
    item = response.json["data"]["circulars"][0]
    assert item["id"] == "A" and item["match"]["matched_fields"] == ["title"]
    assert "signatories" not in item and "status" not in item and "is_active" not in item
    page, count = [call.kwargs for call in client.search.call_args_list]
    assert page["collapse"] == {"field": "circular_db_id"}
    assert page["from_"] == page["size"] == 1
    assert page["sort"] == [{"_score": "desc"}, {"issue_date": "desc"}, {"circular_db_id": "asc"}]
    assert response.json["search"]["sort"] == "score"
    assert page["query"] == count["query"]
    assert page["query"]["bool"]["should"][0]["match_phrase"]["title"]["query"] == "margin collection"
    assert {"term": {"applicable_to_nse": False}} in page["query"]["bool"]["filter"]
    assert count["size"] == 0 and count["aggs"]["ids"]["composite"]["after"] == {"id": "Z"}
    client.close_point_in_time.assert_called_once_with(id="new")


@pytest.mark.parametrize("param", ["status=FETCHED", "signatory=Sam", "active_only=true",
                                   "search_scope=body", "match_mode=fuzzy", "sort=unknown"])
def test_reject_unsupported_search_options(search, param):
    api, client = search
    assert api.get("/api/circulars?search=margin&" + param).status_code == 400
    client.search.assert_not_called()


@pytest.mark.parametrize("sort,expected", [
    ("score", [{"_score": "desc"}, {"issue_date": "desc"}, {"circular_db_id": "asc"}]),
    ("date", [{"issue_date": "desc"}, {"_score": "desc"}, {"circular_db_id": "asc"}]),
])
def test_sort_matching_circulars_before_pagination(search, sort, expected):
    api, client = search
    client.open_point_in_time.return_value = {"id": "snapshot"}
    client.search.return_value = {
        "hits": {"hits": []},
        "aggregations": {"ids": {"buckets": [{"doc_count": 3}] * 15}},
    }

    response = api.get(f"/api/circulars?search=margin&sort={sort}&limit=10&offset=10&source=SEBI")

    assert response.status_code == 200
    assert response.json["search"]["sort"] == sort
    assert response.json["pagination"]["total"] == 15
    page = client.search.call_args.kwargs
    assert page["sort"] == expected
    assert page["track_scores"] is True
    assert page["from_"] == 10 and page["size"] == 10
    assert page["collapse"]["field"] == "circular_db_id"
    assert {"terms": {"source": ["SEBI"]}} in page["query"]["bool"]["filter"]


def test_only_highlight_matching_fields_and_distinct_passages():
    passage = {
        "_source": {"chunk_index": 1}, "matched_queries": ["content"],
        "highlight": {"chunk_text": ["<mark>Margin collection</mark> rules"]},
    }
    item = ElasticsearchClient._circular_item({
        "_source": {"circular_db_id": "A"}, "_score": 5,
        "matched_queries": ["content"],
        "highlight": {"title": ["<mark>Margin</mark> report"]},
        "inner_hits": {"passages": {"hits": {"hits": [passage, passage]}}},
    })
    assert item["match"]["matched_fields"] == ["content"]
    assert item["match"]["title_highlight"] is None
    assert item["match"]["snippets"] == [{"chunk_index": 1, "text": "<mark>Margin collection</mark> rules"}]


def test_circular_number_search_includes_prefix_query(search):
    api, client = search
    client.open_point_in_time.return_value = {"id": "snapshot"}
    client.search.return_value = {
        "hits": {"hits": [{
            "_source": {"circular_db_id": "A", "full_reference": "NSE/SURV/77834"},
            "_score": 1,
            "matched_queries": ["reference"],
        }]},
        "aggregations": {"ids": {"buckets": [{"doc_count": 1}]}},
    }
    response = api.get("/api/circulars?search=7783&search_scope=reference&source=NSE")
    assert response.status_code == 200
    assert response.json["data"]["circulars"][0]["full_reference"] == "NSE/SURV/77834"
    query = client.search.call_args.kwargs["query"]["bool"]
    assert {"terms": {"source": ["NSE"]}} in query["filter"]
    assert query["should"] == [{"bool": {
        "_name": "reference",
        "should": [
            {"match": {"full_reference": {"query": "7783", "operator": "and", "boost": 5}}},
            {"match_bool_prefix": {"full_reference": {"query": "7783", "operator": "and"}}},
        ],
        "minimum_should_match": 1,
    }}]


def test_timeout_closes_snapshot_without_returning_partial_results(search):
    api, client = search
    client.open_point_in_time.return_value = {"id": "snapshot"}
    client.search.return_value = {"timed_out": True}
    assert api.get("/api/circulars?search=margin").status_code == 503
    client.close_point_in_time.assert_called_once_with(id="snapshot")
