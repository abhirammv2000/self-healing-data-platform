"""Checks the single-agent and multi-agent comparison itself, without a model: that it scores correctly, counts every
call, notices diagnoses that fell back, keeps diagnoses apart when they run together, and stops at its limit."""
import asyncio
import json
from argparse import Namespace

import pytest
from langchain_core.callbacks import AsyncCallbackManager
from langchain_core.messages import AIMessage
from langchain_core.outputs import ChatGeneration, LLMResult

from eval import agent_comparison as ac
from eval.cases import CASES
from eval.comparison_cases import COMPARISON_CASES, NEW, ORIGINAL
from worker.app.agent import nodes
from worker.app.agent.schemas import ClassificationOutput, DiagnosisOutput, LogAnalysisOutput, RecoveryPlanOutput
from worker.app.agent.usage import node_tag

PRICES = (1.0, 10.0)
BY_ID = {c.id: c for c in COMPARISON_CASES}


class FakeChain:
    """Answers like a chain and reports usage through the callbacks, as a real model does."""

    def __init__(self, node, answer):
        self.node, self.answer = node, answer

    async def ainvoke(self, inputs, config=None):
        manager = AsyncCallbackManager.configure(inheritable_callbacks=config["callbacks"], inheritable_tags=[node_tag(self.node)])
        [run] = await manager.on_chat_model_start({}, [[]])
        await asyncio.sleep(0)  # lets the other diagnoses run in between
        value = self.answer(inputs)
        if isinstance(value, Exception):
            await run.on_llm_error(value)
            raise value
        usage = {"input_tokens": 100, "output_tokens": 20, "total_tokens": 150}  # 30 thinking tokens only in the total
        message = AIMessage(content="", usage_metadata=usage)
        await run.on_llm_end(LLMResult(generations=[[ChatGeneration(message=message)]]))
        return value


def case_for(inputs):
    return next(c for c in COMPARISON_CASES if c.error_message == inputs["error_message"])


def gold_chains(llm=None, **replace):
    """Chains that always give the labelled answer. replace swaps the answer function of one of them."""
    answers = {
        "log_analysis": lambda i: LogAnalysisOutput(failed_step="load", attempt_pattern="x" * 20, error_interpretation="y" * 20),
        "classification": lambda i: ClassificationOutput(
            failure_classification=case_for(i).gold_classification, confidence=0.9, reasoning="r" * 30),
        "recovery_planning": lambda i: RecoveryPlanOutput(recommended_action=case_for(i).gold_action, explanation="e" * 30),
        "tool_decision": lambda i: AIMessage(
            content="", tool_calls=[{"name": "get_circuit_breaker_state", "args": {"pipeline_id": i["pipeline_id"]}, "id": "1"}]),
        "single_agent": lambda i: DiagnosisOutput(
            what_happened="w" * 30, failure_classification=case_for(i).gold_classification, confidence=0.9,
            recommended_action=case_for(i).gold_action, explanation="e" * 30),
    }
    answers.update(replace)
    return {f"_{name}_chain": FakeChain(name, answer) for name, answer in answers.items()}


@pytest.fixture
def install(monkeypatch):
    """ac.install() with fake chains, undone after the test because it changes the nodes module."""
    for name in [*nodes.build_chains(nodes._llm), "get_circuit_breaker_state"]:
        monkeypatch.setattr(nodes, name, getattr(nodes, name))

    def do(**replace):
        monkeypatch.setattr(nodes, "build_chains", lambda llm: gold_chains(**replace))
        return ac.install(llm=None)

    return do


# ---- the cases ----

def test_every_original_case_is_used_except_the_ones_about_a_failed_log_analysis():
    left_out = {c.id for c in CASES} - {c.id for c in ORIGINAL}
    assert len(left_out) == 3
    assert all(i.startswith("degraded-") for i in left_out)
    assert len({c.id for c in COMPARISON_CASES}) == len(ORIGINAL) + len(NEW) == 55


def test_the_labels_of_the_original_cases_are_unchanged():
    originals = {c.id: c for c in CASES}
    for c in ORIGINAL:
        assert (c.gold_classification, c.gold_action) == (originals[c.id].gold_classification, originals[c.id].gold_action)


@pytest.mark.parametrize("case", COMPARISON_CASES, ids=lambda c: c.id)
def test_a_run_context_has_the_shape_the_executor_writes(case):
    context = json.loads(case.run_context_json())
    assert context["run_status"] == "failed"
    for attempt in context["step_attempts"]:
        assert set(attempt) == {"step_order", "step_type", "attempt", "status", "error", "delay"}
        assert (attempt["status"] == "failed") == (attempt["error"] is not None)
    if context["step_attempts"]:
        assert context["step_attempts"][-1]["status"] == "failed"
    # the label must not be readable from what the model is given
    assert "gold" not in case.run_context_json() and case.id not in case.run_context_json()


# ---- running ----

async def test_both_versions_are_scored_right_when_every_answer_is_right(install):
    routes = install()
    for case in COMPARISON_CASES[:5]:
        for arm in ac.ARMS:
            record = await ac.diagnose(arm, case, routes)
            assert ac.is_right(record, "both")
            assert record["degraded"] == []


async def test_every_call_is_counted_with_its_thinking_tokens(install):
    routes = install()
    multi = await ac.diagnose("multi", NEW[0], routes)
    single = await ac.diagnose("single", NEW[0], routes)

    assert [c["node"] for c in multi["calls"]] == ["log_analysis", "classification", "tool_decision", "recovery_planning"]
    assert [c["node"] for c in single["calls"]] == ["single_agent"]
    assert all(c["output_tokens"] == 50 for c in multi["calls"] + single["calls"])
    assert ac.cost(multi, PRICES) == pytest.approx(4 * (100 * 1.0 + 50 * 10.0) / 1e6)


async def test_the_breaker_state_of_the_case_reaches_both_versions(install):
    seen = {}

    def plan(inputs):
        seen["multi"] = inputs["tool_results_block"]
        return RecoveryPlanOutput(recommended_action="escalate", explanation="e" * 30)

    def single(inputs):
        seen["single"] = inputs["breaker_state"]
        return DiagnosisOutput(what_happened="w" * 30, failure_classification="network", confidence=0.9,
                               recommended_action="escalate", explanation="e" * 30)

    routes = install(recovery_planning=plan, single_agent=single)
    case = BY_ID["breaker-open-timeout"]
    assert (await ac.diagnose("multi", case, routes))["breaker_checked"]
    assert (await ac.diagnose("single", case, routes))["breaker_checked"]
    assert seen["multi"] == seen["single"] == case.breaker
    assert "state=open" in case.breaker


async def test_a_diagnosis_that_fell_back_is_marked(install):
    routes = install(log_analysis=lambda i: RuntimeError("503"), single_agent=lambda i: RuntimeError("503"))
    multi = await ac.diagnose("multi", NEW[0], routes)
    single = await ac.diagnose("single", NEW[0], routes)
    assert multi["degraded"] == ["log_analysis"]
    assert single["degraded"] == ["classification", "recovery_plan"]
    assert multi["calls"][0]["error"].startswith("RuntimeError")


async def test_diagnoses_running_together_do_not_mix(install):
    routes = install()
    records = await asyncio.gather(*(ac.diagnose(arm, c, routes) for c in COMPARISON_CASES[:12] for arm in ac.ARMS))
    for r in records:
        assert ac.is_right(r, "both"), r["case"]
        assert len(r["calls"]) == (4 if r["arm"] == "multi" else 1)


# ---- the spending limit ----

def run_args(tmp_path, **overrides):
    return Namespace(**{**dict(provider="gemini", model="gemini-3.6-flash", repeats=1, limit=10, concurrency=1,
                               max_usd=0.0, out=str(tmp_path / "out.jsonl")), **overrides})


async def test_a_run_stops_at_the_limit_and_goes_on_later(install, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(ac, "make_llm", lambda provider, model: None)
    monkeypatch.setitem(ac.PRICES, "gemini-3.6-flash", PRICES)
    install()
    await ac.run(run_args(tmp_path, max_usd=0.005))  # a call here is worth $0.0006
    first = ac.load(tmp_path / "out.jsonl")
    spent = sum(ac.cost(r, PRICES) for r in first)
    assert 0.005 <= spent < 0.005 + 4 * 0.0006 + 1e-9  # over by one diagnosis at most
    assert "limit $0.005" in capsys.readouterr().out

    await ac.run(run_args(tmp_path, max_usd=0.005))
    assert ac.load(tmp_path / "out.jsonl") == first  # money already spent counts

    await ac.run(run_args(tmp_path, max_usd=1.0))
    everything = ac.load(tmp_path / "out.jsonl")
    assert len(everything) == 20
    assert len({(r["case"], r["arm"], r["repeat"]) for r in everything}) == 20


async def test_a_call_the_service_refuses_stops_the_run_and_is_not_scored(install, tmp_path, monkeypatch):
    refuse = RuntimeError("402 prepayment credits are depleted")
    install(classification=lambda i: refuse, single_agent=lambda i: refuse)
    monkeypatch.setattr(ac, "make_llm", lambda *a: None)
    monkeypatch.setitem(ac.PRICES, "gemini-3.6-flash", PRICES)
    args = run_args(tmp_path, max_usd=100)
    await ac.run(args)
    assert not (tmp_path / "out.jsonl").exists()
    [refused] = ac.load(tmp_path / "out.errors.jsonl")
    assert "402" in json.dumps(refused["calls"])


async def test_a_paid_model_without_a_price_is_refused(tmp_path):
    with pytest.raises(SystemExit, match="no price"):
        await ac.run(run_args(tmp_path, model="gemini-9"))


# ---- the statistics ----

def record(case, arm, right, repeat=0):
    gold = BY_ID[case]
    return {"case": case, "group": gold.group, "arm": arm, "repeat": repeat, "seconds": 1.0, "degraded": [], "calls": [],
            "classification": gold.gold_classification,
            "action": gold.gold_action if right else "retry"}


def test_a_case_counts_once_however_often_it_was_repeated():
    ids = [c.id for c in COMPARISON_CASES[:4]]
    records = [record(i, arm, right=(arm == "single" or i != ids[0]), repeat=n) for i in ids for n in range(3) for arm in ac.ARMS]
    s = ac.summarize(records, PRICES)
    assert s["pairs"] == 12
    assert s["paired"]["action"]["single_minus_multi"] == pytest.approx(0.25)
    assert s["paired"]["action"]["cases_single_better"] == 1  # not 3
    assert s["paired"]["action"]["p"] == 1.0
    assert s["arms"]["multi"]["same_answer_every_repeat"] == 1.0


def test_only_cases_both_versions_finished_are_compared():
    a, b = (c.id for c in COMPARISON_CASES[:2])
    s = ac.summarize([record(a, "multi", True), record(a, "single", True), record(b, "multi", True)], PRICES)
    assert s["pairs"] == 1


def test_the_sign_test_matches_known_values():
    assert ac.sign_test(0, 0) == 1.0
    assert ac.sign_test(5, 5) == 1.0
    assert ac.sign_test(6, 0) == pytest.approx(2 / 64)
    assert ac.sign_test(1, 9) == pytest.approx(22 / 1024)


def test_an_alternate_answer_only_counts_when_asked_for():
    r = {**record("trail-502-three-times", "multi", True), "action": "pause_schedule"}
    assert not ac.is_right(r, "action")
    assert ac.is_right(r, "action", lenient=True)
