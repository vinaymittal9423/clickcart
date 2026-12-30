from unittest import mock

import pytest

from tests.local_aws import LocalAws


@pytest.fixture
def aws():
    with LocalAws() as local:
        yield local


def run(aws, scenario, visitor="v1"):
    started = aws.call({"action": "start", "scenario": scenario, "visitor": visitor})
    assert started["ok"], started
    return aws.finish(started["data"]["run_id"])


def by_name(result):
    return {s["name"]: s for s in result["states"]}


def test_clean_run_publishes_every_order(aws):
    result = run(aws, "clean")
    states = by_name(result)
    assert result["status"] == "SUCCEEDED"
    assert states["Validate"]["metrics"] == {"orders accepted": 2000, "orders rejected": 0}
    table = states["Publish"]["table"]
    assert table["columns"] == ["category", "orders", "units", "revenue"]
    assert sum(row[1] for row in table["rows"]) == 2000
    assert states["BuildMart"]["metrics"]["bytes scanned"] > 0


def test_bad_rows_are_set_aside_and_the_rest_published(aws):
    states = by_name(run(aws, "bad_rows"))
    accepted, rejected = states["Validate"]["metrics"].values()
    assert accepted + rejected == 2000 and 150 < rejected < 330
    assert sum(row[1] for row in states["Publish"]["table"]["rows"]) == accepted


def test_outage_is_retried_until_it_recovers(aws):
    result = run(aws, "outage")
    validate = by_name(result)["Validate"]
    assert result["status"] == "SUCCEEDED"
    assert validate["attempts"] == 3
    assert [e["error"] for e in validate["errors"]] == ["SourceUnavailable"] * 2


def test_corrupt_delivery_stops_before_publishing(aws):
    result = run(aws, "corrupt")
    states = by_name(result)
    assert result["status"] == "FAILED" and "30%" in result["error"]
    assert states["StopRun"]["status"] == "failed" and "BuildMart" not in states
    assert "Contents" not in aws.s3.list_objects_v2(Bucket="lake", Prefix="marts/")


def athena_states(aws, *states):
    """Make Athena report these states, one for each time the Lambda asks."""
    answers = [{"QueryExecution": {"Status": {"State": s, "StateChangeReason": "bad SQL"},
                                   "Statistics": {"DataScannedInBytes": 7}}} for s in states]
    return mock.patch.multiple(
        aws.athena, create=True, start_query_execution=mock.Mock(return_value={"QueryExecutionId": "q"}),
        get_query_execution=mock.Mock(side_effect=answers), stop_query_execution=mock.Mock())


def test_query_waits_until_athena_has_finished(aws):
    import steps
    with athena_states(aws, "QUEUED", "RUNNING", "SUCCEEDED"):
        assert steps.handler({"step": "read", "sql": "SELECT 1"}, None) == {"query_id": "q", "scanned_bytes": 7}
        assert aws.athena.get_query_execution.call_count == 3


def test_failed_query_fails_the_run(aws):
    with athena_states(aws, "FAILED"):
        result = run(aws, "clean")
    assert result["status"] == "FAILED" and "bad SQL" in result["error"]
    assert "Publish" not in by_name(result)


def test_slow_query_is_stopped(aws):
    import steps
    with athena_states(aws, "RUNNING", "RUNNING", "RUNNING"), pytest.raises(TimeoutError):
        try:
            steps._query("SELECT 1", wait_seconds=0.3)
        finally:
            aws.athena.stop_query_execution.assert_called_once_with(QueryExecutionId="q")


@pytest.mark.parametrize("question", ["top_products", "busy_hours", "city_rank", "rejects"])
def test_every_question_runs(aws, question):
    run_id = run(aws, "bad_rows")["run_id"]
    answer = aws.call({"action": "ask", "run_id": run_id, "question": question, "visitor": "v1"})
    assert answer["ok"] and answer["data"]["table"]["rows"]


def test_daily_limits(aws):
    results = [aws.call({"action": "start", "scenario": "clean", "visitor": "same"}) for _ in range(7)]
    assert [r["ok"] for r in results] == [True] * 6 + [False]
    assert results[-1]["code"] == "visitor_limit"
    others = [aws.call({"action": "start", "scenario": "clean", "visitor": f"other{i}"}) for i in range(25)]
    assert [r["ok"] for r in others] == [True] * 24 + [False]
    assert others[-1]["code"] == "site_limit"


@pytest.mark.parametrize("event", [
    {"action": "start", "scenario": "drop everything"},
    {"action": "status", "run_id": "x' OR '1'='1"},
    {"action": "ask", "run_id": "r1", "question": "top_products"},
    {"action": "ask", "run_id": "r" + "0" * 16, "question": "SELECT 1"},
    {"action": "status", "run_id": None},
    {"action": "delete"},
])
def test_unexpected_input_is_refused(aws, event):
    assert aws.call(event)["code"] == "bad_request"
