"""The single-agent version makes one model call and has to leave the graph state looking exactly as the
multi-agent version leaves it, because the code after the graph does not know which one ran."""
import json
from unittest.mock import AsyncMock

import pytest

from shared import config
from worker.app.agent import diagnostic_agent as da
from worker.app.agent import nodes
from worker.app.agent import retrieval_node as rn
from worker.app.agent.index_incident import build_run_failure_text
from worker.app.agent.schemas import DiagnosisOutput
from worker.app.agent.state import RetrievedChunk, classification_sentinel, recovery_plan_sentinel


class FakeChain:
    def __init__(self, mock):
        self.ainvoke = mock


RUN_CONTEXT = {
    "run_id": 1,
    "error_type": "IngestionStepError",
    "error_message": "timed out",
    "step_attempts": [
        {"step_type": "ingestion", "attempt": 1, "status": "failed", "error": "timed out"},
        {"step_type": "ingestion", "attempt": 2, "status": "failed", "error": "timed out"},
    ],
}


def make_state(**overrides):
    state = {
        "run_id": 1, "pipeline_id": 7, "tenant_id": 3, "error_type": "IngestionStepError", "error_message": "timed out",
        "run_context_json": json.dumps(RUN_CONTEXT), "log_analysis": None, "classification": None,
        "retrieved_context": [], "recovery_plan": None,
    }
    state.update(overrides)
    return state


DIAGNOSIS = DiagnosisOutput(
    what_happened="Ingestion timed out twice with the same error.", failure_classification="network", confidence=0.9,
    recommended_action="retry_with_backoff", explanation="A timeout is usually temporary, so retry with backoff.",
)


@pytest.fixture
def chain(monkeypatch):
    mock = AsyncMock(return_value=DIAGNOSIS)
    monkeypatch.setattr(nodes, "_single_agent_chain", FakeChain(mock))
    monkeypatch.setattr(nodes, "get_circuit_breaker_state", FakeChain(AsyncMock(return_value="state=closed")))
    return mock


async def test_one_call_fills_both_outputs(chain):
    result = await nodes.single_agent_node(make_state())

    chain.assert_awaited_once()
    assert result["classification"].failure_classification == "network"
    assert result["classification"].confidence == 0.9
    assert result["recovery_plan"].recommended_action == "retry_with_backoff"
    assert result["recovery_plan"].explanation == DIAGNOSIS.explanation


async def test_the_prompt_gets_the_trail_the_context_and_the_breaker(chain, monkeypatch):
    monkeypatch.setattr(nodes, "get_circuit_breaker_state", FakeChain(AsyncMock(return_value="state=open")))
    found = RetrievedChunk(source_type="runbook", source_ref="network.md#x", chunk_text="do this", similarity_score=0.9)

    await nodes.single_agent_node(make_state(retrieved_context=[found]))

    sent = chain.call_args.args[0]
    assert sent["breaker_state"] == "state=open"
    assert "network.md#x" in sent["retrieved_context_block"]
    assert "step_attempts" in sent["run_context_json"]
    # every value the prompt names is supplied, and nothing it does not name
    assert set(sent) == set(nodes.single_agent_prompt.input_variables)


async def test_a_failed_breaker_lookup_does_not_stop_the_diagnosis(chain, monkeypatch):
    monkeypatch.setattr(nodes, "get_circuit_breaker_state", FakeChain(AsyncMock(side_effect=RuntimeError("db down"))))

    result = await nodes.single_agent_node(make_state())

    assert result["recovery_plan"].recommended_action == "retry_with_backoff"
    assert "could not be read" in chain.call_args.args[0]["breaker_state"]


async def test_a_failed_call_returns_the_same_safe_answers_as_the_other_version(chain):
    chain.side_effect = RuntimeError("rate limited")

    result = await nodes.single_agent_node(make_state())

    assert result == {"classification": classification_sentinel(), "recovery_plan": recovery_plan_sentinel()}


def test_the_search_text_matches_how_past_runs_are_indexed():
    # nothing has been classified yet, so the query comes from the attempt trail alone
    query = rn._build_query(make_state())

    assert query == build_run_failure_text(RUN_CONTEXT)
    assert "during ingestion step" in query
    assert "failed 2 times with the same error" in query


async def test_the_graph_runs_retrieval_and_then_one_call(chain, monkeypatch):
    found = RetrievedChunk(source_type="runbook", source_ref="network.md#x", chunk_text="do this", similarity_score=0.9)
    monkeypatch.setattr(da, "retrieval_node", AsyncMock(return_value={"retrieved_context": [found]}))
    # the graph keeps the function it is given, so it has to be built after the replacement
    graph = da._build_single_agent_graph()

    final = await graph.ainvoke(make_state(), config={"configurable": {"thread_id": "1"}})

    chain.assert_awaited_once()
    assert "network.md#x" in chain.call_args.args[0]["retrieved_context_block"]
    assert final["classification"].failure_classification == "network"
    assert final["recovery_plan"].recommended_action == "retry_with_backoff"


def test_a_misspelled_mode_stops_the_process_at_startup(monkeypatch):
    monkeypatch.setenv("DIAGNOSTIC_AGENT_MODE", "singel")
    with pytest.raises(ValueError, match="DIAGNOSTIC_AGENT_MODE must be one of multi, single"):
        config._one_of("DIAGNOSTIC_AGENT_MODE", ("multi", "single"), "multi")


def test_the_mode_defaults_to_multi_when_blank(monkeypatch):
    monkeypatch.setenv("DIAGNOSTIC_AGENT_MODE", "")
    assert config._one_of("DIAGNOSTIC_AGENT_MODE", ("multi", "single"), "multi") == "multi"
