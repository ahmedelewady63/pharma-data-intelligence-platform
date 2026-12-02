from common.interfaces import (
    Evidence,
    MatchResult,
    MatchStatus,
    MockDataGuard,
    MockDrugMatcher,
    QualityStatus,
    ValidationResult,
)
from streaming.routing import dedupe_in_batch, route_batch
from streaming.sample_events import make_event

NOW = "2026-11-29T00:00:00+00:00"


class FixedGuard:
    """Test double: returns a chosen status for every record."""

    def __init__(self, status):
        self.status = status

    def validate(self, record, source):
        return ValidationResult(record_id=record["event_id"], status=self.status)

    def validate_batch(self, records, source):
        return [self.validate(r, source) for r in records]


class FixedMatcher:
    """Test double: returns a chosen match status for every record."""

    def __init__(self, status):
        self.status = status

    def match(self, record):
        return MatchResult(
            original_record_id=record["event_id"],
            original_drug_name=record.get("drugname"),
            matched_drug_id="123" if self.status is MatchStatus.MATCHED else None,
            match_status=self.status,
            confidence_score=0.5,
            matching_evidence=(Evidence("test", "fixed"),),
        )

    def match_batch(self, records):
        return [self.match(r) for r in records]


def run(records, guard=None, matcher=None):
    return route_batch(records, guard or MockDataGuard(), matcher or MockDrugMatcher(), 0, NOW)


def test_accepted_goes_to_processed_and_unmatched_is_kept():
    out = run([make_event("E-1-1", "E-1", 1, "ASPIRIN")])
    assert [r["event_id"] for r in out.processed] == ["E-1-1"]
    assert out.processed[0]["match_status"] == "UNMATCHED"
    assert out.rejected == [] and out.needs_review == []


def test_rejected_is_never_matched():
    out = run([make_event("E-2-1", "E-2", 1, "")])
    assert [r["event_id"] for r in out.rejected] == ["E-2-1"]
    assert out.processed == []


def test_missing_required_fields_are_rejected():
    records = [
        make_event("E-3-1", "E-3", 1, None),
        make_event("E-4-1", None, 1, "ASPIRIN"),
        make_event("E-5-1", "E-5", None, "ASPIRIN"),
    ]
    assert len(run(records).rejected) == 3


def test_guard_needs_review_goes_to_processed_and_needs_review():
    out = run([make_event("E-6-1", "E-6", 1, "X")], guard=FixedGuard(QualityStatus.NEEDS_REVIEW))
    assert len(out.processed) == 1
    assert out.needs_review[0]["review_reason"] == "guard"


def test_match_needs_review_and_conflict_go_to_needs_review():
    for status in (MatchStatus.NEEDS_REVIEW, MatchStatus.CONFLICT):
        out = run(
            [make_event("E-7-1", "E-7", 1, "X")],
            guard=FixedGuard(QualityStatus.ACCEPTED),
            matcher=FixedMatcher(status),
        )
        assert len(out.processed) == 1
        assert out.needs_review[0]["review_reason"] == "match"


def test_matched_row_is_not_sent_to_needs_review():
    out = run(
        [make_event("E-8-1", "E-8", 1, "X")],
        guard=FixedGuard(QualityStatus.ACCEPTED),
        matcher=FixedMatcher(MatchStatus.MATCHED),
    )
    assert out.needs_review == [] and out.processed[0]["matched_drug_id"] == "123"


def test_duplicate_event_id_inside_a_batch_is_dropped_and_counted():
    one = make_event("E-9-1", "E-9", 1, "X")
    kept, dropped = dedupe_in_batch([one, dict(one)])
    assert len(kept) == 1 and dropped == 1
    assert run([one, dict(one)]).metrics["duplicate_rows"] == 1


def test_every_output_row_has_event_id_even_when_it_was_missing():
    out = run([make_event(None, None, None, None)])
    assert out.rejected[0]["event_id"].startswith("raw-")  # stable hash of the text


def test_metrics_add_up():
    records = [make_event("E-1-1", "E-1", 1, "A"), make_event("E-2-1", "E-2", 1, "")]
    m = run(records).metrics
    assert m["input_rows"] == 2 and m["processed_rows"] == 1 and m["rejected_rows"] == 1
