"""Behavioral tests for LLM-first circular reference extraction.

Uses a fake structured-output client: tests are deterministic and make no
network requests or database writes.
"""
from __future__ import annotations

import pytest

from ingestion.processor.reference_extractor import (
    TitleExtraction,
    TitleMention,
    MentionClassification,
    MentionExtraction,
    _evidence_span,
    _find_identifier_span,
    chunk_text,
    extract_reference_edges,
    get_relationship_context,
    ground_master,
    resolve_master,
)


class FakeLLM:
    def __init__(self, extraction: list[list[dict]], classifications: list[list[dict]]):
        self.extraction = list(extraction)
        self.classifications = list(classifications)
        self.calls: list[tuple[int, str]] = []

    def create_completions_parallel(self, *, prompts, model, response_model, **kwargs):
        if response_model is TitleExtraction:
            return [TitleExtraction(mentions=[]) for _ in prompts]
        self.calls.append((len(prompts), response_model.__name__))
        if response_model is MentionExtraction:
            assert len(prompts) == len(self.extraction)
            return [MentionExtraction.model_validate({"mentions": items}) for items in self.extraction]
        assert response_model is MentionClassification
        return [MentionClassification.model_validate({"relations": self.classifications.pop(0)})]


def run(text: str, llm: FakeLLM):
    return extract_reference_edges(
        text,
        source_circular_number="NSE/FAOP/99999",
        source_full_reference="NSE/FAOP/99999",
        llm_client=llm,
        model="fake",
    )


def mention(number: str, evidence: str) -> dict:
    return {"circular_number": number, "evidence": evidence}


def decision(index: int, relation: str, actor: bool = True) -> dict:
    return {
        "mention_id": str(index),
        "relationship_type": relation,
        "current_circular_is_actor": actor,
    }


def test_amend_and_reference_from_one_clause():
    sentence = (
        "This circular amends NSE/FAOP/73791 and refers to "
        "SEBI/HO/MIRSD/CRADT/CIR/P/2020/53."
    )
    llm = FakeLLM(
        extraction=[[mention("NSE/FAOP/73791", sentence),
                     mention("SEBI/HO/MIRSD/CRADT/CIR/P/2020/53", sentence)]],
        classifications=[[decision(0, "amends"), decision(1, "references", False)]],
    )
    edges = run(sentence, llm)
    assert {(x.circular_number, x.relationship_type) for x in edges} == {
        ("NSE/FAOP/73791", "amends"),
        ("SEBI/HO/MIRSD/CRADT/CIR/P/2020/53", "references"),
    }


def test_hallucinated_identifier_is_rejected_before_classification():
    text = "There is no earlier circular referenced here."
    llm = FakeLLM(
        extraction=[[mention("NSE/FAOP/73791", "NSE/FAOP/73791 was amended")]],
        classifications=[],
    )
    assert run(text, llm) == []
    assert llm.calls == [(1, "MentionExtraction")] * 3


def test_current_circular_is_not_a_reference():
    text = "Circular NSE/FAOP/99999 is issued today."
    llm = FakeLLM(
        extraction=[[mention("NSE/FAOP/99999", text)]],
        classifications=[],
    )
    assert run(text, llm) == []


def test_passive_voice_does_not_reverse_graph_direction():
    text = "Circular NSE/FAOP/73791 was modified by NSE/FAOP/70000 in 2024."
    llm = FakeLLM(
        extraction=[[mention("NSE/FAOP/73791", text)]],
        classifications=[[decision(0, "modifies", False)]],
    )
    edges = run(text, llm)
    assert len(edges) == 1
    assert edges[0].relationship_type == "references"


def test_duplicate_mentions_deduplicate_target_and_relation():
    sentence = "This circular modifies NSE/FAOP/73791."
    text = sentence + "\n" + sentence
    llm = FakeLLM(
        extraction=[[mention("NSE/FAOP/73791", sentence)]],
        classifications=[[decision(0, "modifies")]],
    )
    edges = run(text, llm)
    assert len(edges) == 1
    assert edges[0].relationship_type == "modifies"


def test_no_partial_graph_on_failed_model_batch():
    text = "As stated in circular NSE/FAOP/73791."
    class FailingLLM:
        def create_completions_parallel(self, **kwargs):
            return [None]
    with pytest.raises(RuntimeError, match="incomplete"):
        run(text, FailingLLM())


def test_no_partial_graph_on_missing_classification():
    text = "This circular modifies NSE/FAOP/73791."
    llm = FakeLLM(
        extraction=[[mention("NSE/FAOP/73791", text)]],
        classifications=[[]],
    )
    with pytest.raises(RuntimeError, match="omitted"):
        run(text, llm)


def test_chunk_coverage_and_whitespace_grounding():
    text = "A" * 1900 + "\n" + "Circular NSE/FAOP/73791 applies." + "\n" + "B" * 5000
    chunks = chunk_text(text, max_chars=1200, overlap=250)
    assert "NSE/FAOP/73791" in "".join(chunks)
    assert len(chunks) > 1
    assert _evidence_span("See NSE/FAOP/\n73791", "NSE/FAOP/ 73791") is not None

def test_sebi_2019_investment_policy_implicit_modification_uses_following_paragraph():
    """The 2019 SEBI circular changes the 2016 investment policy in paragraph 2."""
    source_id = "SEBI/HO/MRD2/DCAP/CIR/P/2019/145"
    old_id = "SEBI/HO/MRD/DRMNP/CIR/P/2016/54"
    reference_sentence = (
        "1. SEBI vide circular SEBI/HO/MRD/DRMNP/CIR/P/2016/54 dated "
        "May 04, 2016 permitted Clearing Corporations to invest in "
        "Fixed Deposits, Government Securities and Liquid Funds."
    )
    modification_paragraph = (
        "2. Upon a review of investment avenues available for Clearing "
        "Corporations, it has been decided to permit investments in "
        "Overnight Funds. Combined investments in Liquid Funds and Overnight "
        "Funds shall not exceed ten percent of total investible resources."
    )
    text = (
        f"CIRCULAR\\n{source_id} November 28, 2019\\n"
        "Subject: Investment Policy of Clearing Corporations\\n"
        f"{reference_sentence}\\n{modification_paragraph}"
    ).replace("\\n", "\n")

    class CapturingLLM(FakeLLM):
        def __init__(self):
            super().__init__(
                extraction=[[mention(old_id, reference_sentence)]],
                classifications=[[decision(0, "modifies")]],
            )
            self.classification_prompt = ""

        def create_completions_parallel(self, *, prompts, model, response_model, **kwargs):
            if response_model is MentionClassification:
                self.classification_prompt = prompts[0]
            return super().create_completions_parallel(
                prompts=prompts, model=model, response_model=response_model, **kwargs
            )

    llm = CapturingLLM()
    result = extract_reference_edges(
        text, source_circular_number=source_id, source_full_reference=source_id,
        llm_client=llm, model="fake",
    )
    assert len(result) == 1
    assert result[0].circular_number == old_id
    assert result[0].relationship_type == "modifies"
    # The actual purpose of this test: the relationship model sees paragraph 2,
    # although the referenced ID occurs only in paragraph 1.
    assert modification_paragraph in llm.classification_prompt
    assert reference_sentence in llm.classification_prompt


def test_long_document_relationship_context_includes_next_paragraph():
    reference = "SEBI/HO/MRD/DRMNP/CIR/P/2016/54"
    quote = "Earlier circular " + reference + " permitted only Liquid Funds."
    modification = "Now Overnight Funds are also permitted under the investment policy."
    text = "A" * 12500 + quote + "\n" + modification + "Z" * 5000

    context = get_relationship_context(text, quote)
    assert quote in context
    assert modification in context
    assert len(context) < len(text)


def test_unreliable_first_llm_response_retries_then_classifies():
    source_text = "This circular modifies NSE/FAOP/73791."
    class FirstAttemptEmpty(FakeLLM):
        def __init__(self):
            super().__init__(
                extraction=[[mention("NSE/FAOP/73791", "paraphrased quote")]],
                classifications=[[decision(0, "modifies")]],
            )
            self.extraction_count = 0

        def create_completions_parallel(self, *, prompts, model, response_model, **kwargs):
            if response_model is MentionExtraction:
                self.extraction_count += 1
                if self.extraction_count == 1:
                    self.calls.append((len(prompts), "MentionExtraction"))
                    return [MentionExtraction(mentions=[])]
            return super().create_completions_parallel(
                prompts=prompts, model=model, response_model=response_model, **kwargs
            )

    llm = FirstAttemptEmpty()
    edges = run(source_text, llm)
    assert len(edges) == 1
    assert edges[0].circular_number == "NSE/FAOP/73791"
    assert edges[0].relationship_type == "modifies"
    assert llm.calls == [
        (1, "MentionExtraction"),
        (1, "MentionExtraction"),
        (1, "MentionClassification"),
    ]


def test_inaccurate_llm_evidence_does_not_discard_correct_identifier():
    text = (
        "SEBI vide circular SEBI/HO/MRD/DRMNP/CIR/P/2016/54 dated "
        "May 04, 2016 permitted certain investments."
    )
    llm = FakeLLM(
        extraction=[[
            mention("SEBI/HO/MRD/DRMNP/CIR/P/2016/54",
                    "Incorrect quote: dated May 4, 2016")
        ]],
        classifications=[[decision(0, "modifies")]],
    )
    edges = run(text, llm)
    assert len(edges) == 1
    assert edges[0].circular_number == "SEBI/HO/MRD/DRMNP/CIR/P/2016/54"
    assert "May 04, 2016" in edges[0].evidence
    assert "Incorrect quote" not in edges[0].evidence


def test_line_wrapped_identifier_matches_original_source_without_regex():
    text = "Referenced: SEBI/HO/MRD/DRMNP/CIR/P/2016/\n54 dated May 04, 2016."
    target = "SEBI/HO/MRD/DRMNP/CIR/P/2016/54"
    span = _find_identifier_span(text, target)
    assert span is not None
    assert text[span[0]:span[1]] == "SEBI/HO/MRD/DRMNP/CIR/P/2016/\n54"

    llm = FakeLLM(
        extraction=[[{"circular_number": target}]],
        classifications=[[decision(0, "references", False)]],
    )
    edges = run(text, llm)
    assert len(edges) == 1
    assert edges[0].circular_number == target
    assert "\n54" in edges[0].evidence


def test_identifier_is_not_accepted_as_prefix_of_another_id():
    assert _find_identifier_span(
        "See NSE/FAOP/737910 for details.",
        "NSE/FAOP/73791",
    ) is None


def test_reference_free_chunk_retries_then_returns_empty():
    llm = FakeLLM(extraction=[[]], classifications=[])
    assert run("There are no circular identifiers in this text.", llm) == []
    assert llm.calls == [(1, "MentionExtraction")] * 3


def _stub_reference_processor(monkeypatch, *, dry_run: bool, extracted):
    """Exercise processor mode and status behavior without a real DB or LLM."""
    from types import SimpleNamespace
    from unittest.mock import Mock
    from uuid import uuid4

    import ingestion.processor.reference_extractor as extractor_module

    processor = extractor_module.ReferenceExtractor(object(), dry_run=dry_run)
    processor.reference_repo = Mock()
    processor.processor_repo = Mock()
    processor._get_pdf_path = Mock(return_value="/not/a/real/pdf")
    processor._extract_text = Mock(return_value="source circular text")
    processor._resolve_target = Mock(return_value=None)
    monkeypatch.setattr(extractor_module, "get_llm_provider", lambda provider: object())
    monkeypatch.setattr(
        extractor_module, "extract_reference_edges",
        lambda *args, **kwargs: list(extracted),
    )
    from datetime import date

    record = SimpleNamespace(
        title="Source circular", issue_date=date(2019, 11, 28),
        id=uuid4(),
        source="SEBI",
        circular_id="SEBI/HO/MRD2/DCAP/CIR/P/2019/145",
        full_reference="SEBI/HO/MRD2/DCAP/CIR/P/2019/145",
    )
    return processor, record


def test_default_mode_replaces_references_and_marks_completed(monkeypatch, capsys):
    from uuid import uuid4

    from ingestion.processor.reference_extractor import EvidenceReference

    processor, record = _stub_reference_processor(
        monkeypatch, dry_run=False,
        extracted=[
            EvidenceReference(
                "SEBI/HO/MRD/DRMNP/CIR/P/2016/54", "modifies", "PDF evidence"
            )
        ],
    )
    target_id = uuid4()
    processor._resolve_target.return_value = target_id
    processor.reference_repo.replace_references.return_value = 1

    assert processor.run(record) is True

    processor.reference_repo.replace_references.assert_called_once()
    source_id, references = processor.reference_repo.replace_references.call_args.args
    assert source_id == record.id
    assert len(references) == 1
    assert references[0].relationship_type == "modifies"
    assert references[0].target_circular_number == "SEBI/HO/MRD/DRMNP/CIR/P/2016/54"
    assert references[0].target_circular_id == target_id
    processor.processor_repo.mark_task_completed.assert_called_once_with(
        record.id, processor.name
    )
    processor.processor_repo.mark_task_failed.assert_not_called()
    assert '"mode": "WRITE_DB_REPLACE_REFERENCES"' in capsys.readouterr().out


def test_dry_run_only_previews_no_reference_or_status_writes(monkeypatch, capsys):
    from ingestion.processor.reference_extractor import EvidenceReference

    processor, record = _stub_reference_processor(
        monkeypatch, dry_run=True,
        extracted=[
            EvidenceReference(
                "SEBI/HO/MRD/DRMNP/CIR/P/2016/54", "modifies", "PDF evidence"
            )
        ],
    )
    assert processor.run(record) is True
    processor.reference_repo.replace_references.assert_not_called()
    processor.processor_repo.mark_task_completed.assert_not_called()
    processor.processor_repo.mark_task_failed.assert_not_called()
    assert '"mode": "DRY_RUN_NO_DB_WRITES"' in capsys.readouterr().out


def test_zero_extracted_references_succeed_without_replacing_existing_edges(
    monkeypatch, capsys,
):
    processor, record = _stub_reference_processor(
        monkeypatch, dry_run=False, extracted=[],
    )

    assert processor.run(record) is True
    processor.reference_repo.replace_references.assert_not_called()
    processor.processor_repo.mark_task_completed.assert_called_once_with(
        record.id, processor.name
    )
    processor.processor_repo.mark_task_failed.assert_not_called()
    assert '"row_count": 0' in capsys.readouterr().out


def test_zero_references_dry_run_succeeds_without_any_writes(monkeypatch):
    processor, record = _stub_reference_processor(
        monkeypatch, dry_run=True, extracted=[],
    )

    assert processor.run(record) is True
    processor.reference_repo.replace_references.assert_not_called()
    processor.processor_repo.mark_task_completed.assert_not_called()
    processor.processor_repo.mark_task_failed.assert_not_called()


def test_unresolved_target_is_written_as_null_uuid(monkeypatch):
    from ingestion.processor.reference_extractor import EvidenceReference

    processor, record = _stub_reference_processor(
        monkeypatch, dry_run=False,
        extracted=[
            EvidenceReference(
                "SEBI/HO/MRD/DRMNP/CIR/P/2016/54", "references", "PDF evidence"
            )
        ],
    )
    processor.reference_repo.replace_references.return_value = 1

    assert processor.run(record) is True
    _, references = processor.reference_repo.replace_references.call_args.args
    assert references[0].target_circular_id is None


def test_failed_reference_replace_marks_processing_failed(monkeypatch):
    from ingestion.processor.reference_extractor import EvidenceReference

    processor, record = _stub_reference_processor(
        monkeypatch, dry_run=False,
        extracted=[
            EvidenceReference(
                "SEBI/HO/MRD/DRMNP/CIR/P/2016/54", "modifies", "PDF evidence"
            )
        ],
    )
    processor.reference_repo.replace_references.side_effect = RuntimeError(
        "database transaction rolled back"
    )

    assert processor.run(record) is False
    processor.reference_repo.replace_references.assert_called_once()
    processor.processor_repo.mark_task_completed.assert_not_called()
    processor.processor_repo.mark_task_failed.assert_called_once()


def test_master_only_and_mixed_citations_use_same_classifier():
    quote = ("For Debenture Trustees, the Master\nCircular dated August 13, 2025 "
             "was issued.")
    for numbered in (False, True):
        text = quote
        numbers = []
        if numbered:
            text += " The circular also refers to NSE/FAOP/73791."
            numbers.append(mention("NSE/FAOP/73791", "NSE/FAOP/73791"))

        class MixedLLM(FakeLLM):
            def create_completions_parallel(self, *, prompts, model, response_model, **kwargs):
                if response_model is TitleExtraction:
                    return [TitleExtraction.model_validate({"mentions": [{
                        "circular_type": "master", "date": "2025-08-13", "keywords": ["Debenture Trustees"],
                        "evidence": quote.replace("\n", " "),
                    }]})]
                return super().create_completions_parallel(
                    prompts=prompts, model=model, response_model=response_model, **kwargs
                )

        llm = MixedLLM([numbers], [[decision(i, "references", False)
                                    for i in range(len(numbers) + 1)]])
        edges = run(text, llm)
        assert len(edges) == len(numbers) + 1
        assert edges[-1].citation.keywords == ["Debenture Trustees"]
        assert edges[-1].evidence == quote


def test_resolved_master_merges_with_numbered_alias(monkeypatch, capsys):
    from datetime import date
    from types import SimpleNamespace
    from unittest.mock import Mock
    from uuid import uuid4

    from ingestion.processor.reference_extractor import EvidenceReference

    master = TitleMention(circular_type="master", keywords=["Debenture Trustees"], date=date(2025, 8, 13),
                           evidence="Debenture Trustees: Master Circular dated August 13, 2025")
    processor, record = _stub_reference_processor(monkeypatch, dry_run=False, extracted=[
        EvidenceReference("SEBI/ALIAS/2025/123", "references", "printed number"),
        EvidenceReference(None, "supersedes", master.evidence, master),
    ])
    record.issue_date = date(2026, 1, 1)
    target = SimpleNamespace(id=uuid4(), circular_id="MASTER/2025/123",
                             title="Master Circular for DEBENTURE TRUSTEES",
                             issue_date=master.date, is_active=False)
    processor.circular_repo = Mock()
    processor.circular_repo.list_records.return_value = [target]
    processor._resolve_target.return_value = target.id
    assert processor.run(record)
    processor.circular_repo.list_records.assert_called_once_with(source="SEBI_MASTER")
    _, edges = processor.reference_repo.replace_references.call_args.args
    assert [(e.target_circular_number, e.target_circular_id, e.relationship_type)
            for e in edges] == [(target.circular_id, target.id, "supersedes")]
    assert '"resolution": "keywords"' in capsys.readouterr().out


def test_master_resolution_precedence_dates_and_ambiguity():
    from datetime import date
    from types import SimpleNamespace

    def row(id_, title, year):
        return SimpleNamespace(id=id_, title=title, issue_date=date(year, 8, 13))

    source = row(0, "New circular", 2026)
    older = row(1, "Master Circular for Debenture Trustees", 2024)
    target = row(2, "MASTER CIRCULAR  FOR Debenture Trustees", 2025)
    other = row(3, "Specific rules for debenture trustees", 2025)
    future = row(4, target.title, 2027)
    citation = TitleMention(circular_type="master", title="master circular for debenture trustees",
                             keywords=["DEBENTURE TRUSTEES"], date=target.issue_date,
                             evidence="source text")
    records = [older, other, target, future]
    assert resolve_master(citation, records, source) == (target, "title")
    citation.title = "Master Circular on Debenture Trustees"
    assert resolve_master(citation, records, source) == (None, "ambiguous keywords")
    assert resolve_master(citation, [older, target], source) == (target, "keywords")
    citation.title, citation.date = target.title, None
    assert resolve_master(citation, records, source) == (None, "ambiguous title")
    assert resolve_master(citation, [target, future], source) == (target, "title")
    assert resolve_master(citation, [target], target) == (None, "self-reference")
    citation.date = date(2025, 8, 14)
    assert resolve_master(citation, records, source)[0] is None


def test_master_verification_rejects_unsupported_clues_and_effective_date():
    from datetime import date

    quote = ("For Debenture Trustees, the Master Circular dated August 13, 2025 "
             "is effective from September 1, 2025.")
    mention = TitleMention(circular_type="master", title="Master Circular for Debenture Trustees",
                            keywords=["Debenture Trustees", "Depositories"],
                            date=date(2025, 8, 13), evidence=quote)
    verified = ground_master(mention, quote)
    assert verified.title is None
    assert verified.keywords == ["Debenture Trustees"]
    mention.date = date(2025, 9, 1)
    assert ground_master(mention, quote) is None


def test_replacement_preserves_previous_master_on_ambiguous_rerun():
    from unittest.mock import MagicMock
    from uuid import uuid4

    from ingestion.repository.circular_reference_repository import (
        CircularReference, CircularReferenceRepository,
    )

    pool = MagicMock()
    cursor = pool.acquire.return_value.__enter__.return_value.cursor.return_value
    cursor.fetchall.return_value = [(uuid4(),)]
    repo = CircularReferenceRepository(pool)
    with pytest.raises(RuntimeError, match="existing master link"):
        repo.replace_references(
            uuid4(), [CircularReference("references", "NSE/FO/123", uuid4())],
            protect_master_targets=True,
        )
    assert all("DELETE FROM" not in call.args[0] for call in cursor.execute.call_args_list)


def test_numbered_sebi_master_fallback_and_lookup_failure(monkeypatch):
    from unittest.mock import Mock
    from uuid import uuid4

    from ingestion.processor.reference_extractor import EvidenceReference, ReferenceExtractor

    processor = ReferenceExtractor(object())
    processor.circular_repo = Mock()
    processor.circular_repo.get_record_by_full_reference.return_value = None
    target = Mock(id=uuid4())
    processor.circular_repo.get_record_by_circular_id.side_effect = [None, target]
    assert processor._resolve_target("SEBI/TEST/123", "NSE") == target.id
    assert [call.kwargs["source"] for call in
            processor.circular_repo.get_record_by_circular_id.call_args_list] == ["SEBI", "SEBI_MASTER"]

    master = TitleMention(circular_type="master", title="Master Circular for Stock Exchanges",
                           evidence="See Master Circular for Stock Exchanges.")
    processor, source = _stub_reference_processor(monkeypatch, dry_run=False, extracted=[
        EvidenceReference(None, "references", master.evidence, master),
    ])
    processor.circular_repo = Mock()
    processor.circular_repo.list_records.side_effect = RuntimeError("lookup unavailable")
    assert processor.run(source) is False
    processor.reference_repo.replace_references.assert_not_called()


def test_dated_stock_exchanges_master_with_clause_keywords():
    from datetime import date
    from types import SimpleNamespace

    issued = date(2024, 12, 30)
    source = SimpleNamespace(id=0, issue_date=date(2026, 10, 20))
    target = SimpleNamespace(id=1, issue_date=issued,
                             title="Master Circular on Stock Exchanges & Clearing Corporations")
    subject = "Stock Exchanges and Clearing Corporations"
    for prefix, extra in [
        ("Master circular for ", ["currency derivatives contracts", "underlying exposure", "Clause 5.3.2.3"]),
        ("SEBI Master Circular for ", ["threshold limits", "unhedged positions in foreign exchange"]),
    ]:
        mention = TitleMention(circular_type="master", title=prefix + subject, keywords=[subject, *extra, "Clause 5.3.3"],
                                date=issued, evidence="cited passage")
        assert resolve_master(mention, [target], source) == (target, "keywords")
        second = SimpleNamespace(id=2, issue_date=issued, title=target.title + " (supplement)")
        assert resolve_master(mention, [target, second], source) == (None, "ambiguous keywords")
        assert resolve_master(mention, [], source) == (None, "no eligible SEBI_MASTER record dated 2024-12-30")

    boilerplate = TitleMention(circular_type="master", keywords=["requirements, terms and conditions"],
                                date=issued, evidence="All other requirements, terms and conditions...")
    assert resolve_master(boilerplate, [target], source)[0] is None


def test_mixed_title_list_and_standalone_dates(monkeypatch, capsys):
    from datetime import date
    from types import SimpleNamespace
    from unittest.mock import Mock
    from uuid import uuid4

    titles = [
        "Master Circular for Stock Exchanges and Clearing Corporations",
        "Master Circular for Depositories",
        "Master Circular for Commodity Derivatives Segment",
        "Business Continuity for Interoperable Segments of Stock Exchanges",
    ]
    dates = ["2024-12-30", "2024-12-03", "2023-08-04", "2024-11-28"]
    quotes = [
        titles[0] + " dated December 30, 2024",
        titles[1] + " dated December 03, 2024",
        titles[2] + " date d August 04, 2023",
        f'Circular dated November 28, 2024 captioned “ {titles[3]}”.',
    ]
    mentions = [
        dict(circular_type="master" if i < 3 else "regular", date=dates[i],
             title=quotes[i] if i < 3 else titles[i], evidence=quotes[i].replace("date d", "dated"))
        for i in range(4)
    ]

    class Mixed(FakeLLM):
        def create_completions_parallel(self, *, response_model, **kwargs):
            if response_model is TitleExtraction:
                return [TitleExtraction(mentions=mentions)]
            return super().create_completions_parallel(response_model=response_model, **kwargs)

    noise = ["DEC 10, 2024", "FEB 11, 2026"]
    llm = Mixed([[mention(v, v) for v in noise]], [[decision(i, "references") for i in range(4)]])
    edges = run("\n".join(quotes + noise), llm)
    assert [edge.citation.title for edge in edges] == titles
    assert edges[2].evidence == quotes[2]
    processor, source = _stub_reference_processor(monkeypatch, dry_run=True, extracted=edges)
    source.issue_date = date(2026, 1, 1)
    targets = [SimpleNamespace(id=uuid4(), circular_id=f"ID/{i}", title=title,
                               issue_date=date.fromisoformat(dates[i]))
               for i, title in enumerate(titles)]
    processor.circular_repo = Mock()
    processor.circular_repo.list_records.return_value = targets[:3]
    processor.circular_repo.find_regular_by_title.return_value = targets[3:]
    assert processor.run(source)
    processor.circular_repo.find_regular_by_title.assert_called_once_with(
        title=titles[3], issuer=None, issued=targets[3].issue_date,
        as_of=source.issue_date, exclude_id=source.id,
    )
    preview = capsys.readouterr().out
    assert '"row_count": 4' in preview
    assert all(str(target.id) in preview for target in targets)
    processor.reference_repo.replace_references.assert_not_called()


@pytest.mark.parametrize("issuer", ["SEBI", "NSE"])
def test_regular_only_title_pass(issuer):
    title = "Reporting requirements"
    quote = f"{issuer} circular titled {title}"

    class Regular(FakeLLM):
        def create_completions_parallel(self, *, response_model, **kwargs):
            if response_model is TitleExtraction:
                return [TitleExtraction(mentions=[TitleMention(
                    circular_type="regular", title=title, issuer=issuer, evidence=quote
                )])]
            return super().create_completions_parallel(response_model=response_model, **kwargs)

    edges = run(quote, Regular([[]], [[decision(0, "clarifies")]]))
    assert edges[0].citation.issuer == issuer
    assert edges[0].citation.date is None
    assert edges[0].relationship_type == "clarifies"


def test_regular_grounding_rejects_invented_fields_and_effective_date():
    from ingestion.processor.reference_extractor import ground_title

    quote = "Circular titled Reporting Rules dated May 1, 2024 effective June 1, 2024"
    data = dict(circular_type="regular", title="Reporting Rules", evidence=quote)
    for change in [dict(issuer="NSE"), dict(title="Other rules"), dict(date="2024-06-01")]:
        assert ground_title(TitleMention(**(data | change)), quote) is None


@pytest.mark.parametrize("count,reason", [(0, "no matching title"), (2, "ambiguous title")])
def test_unresolved_regular_preview(monkeypatch, capsys, count, reason):
    from unittest.mock import Mock
    from ingestion.processor.reference_extractor import EvidenceReference

    citation = TitleMention(circular_type="regular", title="Reporting Rules",
                            evidence="Circular titled Reporting Rules")
    processor, record = _stub_reference_processor(monkeypatch, dry_run=True, extracted=[
        EvidenceReference(None, "references", citation.evidence, citation),
    ])
    processor.circular_repo = Mock()
    processor.circular_repo.find_regular_by_title.return_value = [Mock() for _ in range(count)]
    assert processor.run(record)
    preview = capsys.readouterr().out
    assert '"row_count": 0' in preview
    assert '"unresolved_regular_mentions"' in preview and reason in preview
    processor.reference_repo.replace_references.assert_not_called()


def test_unresolved_regular_protects_previous_link():
    from unittest.mock import MagicMock
    from uuid import uuid4
    from ingestion.repository.circular_reference_repository import (
        CircularReference, CircularReferenceRepository,
    )

    pool = MagicMock()
    cursor = pool.acquire.return_value.__enter__.return_value.cursor.return_value
    cursor.fetchall.return_value = [(uuid4(),)]
    with pytest.raises(RuntimeError, match="existing regular link"):
        CircularReferenceRepository(pool).replace_references(
            uuid4(), [CircularReference("references", "NSE/FO/123", uuid4())],
            protect_regular_targets=True,
        )
    assert all("DELETE FROM" not in call.args[0] for call in cursor.execute.call_args_list)


def test_regular_citation_mislabeled_as_master_uses_printed_label():
    from ingestion.processor.reference_extractor import ground_title

    quote = "Circular dated November 28, 2024 captioned “Reporting for NSE members”"
    mention = TitleMention(circular_type="master", title="Reporting for NSE members",
                           date="2024-11-28", evidence=quote)
    grounded = ground_title(mention, quote)
    assert grounded.circular_type == "regular"
    assert grounded.issuer is None
