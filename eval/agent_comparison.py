"""Runs the single-agent and multi-agent versions of the diagnostic agent on the same cases and compares them.

    python -m eval.agent_comparison run --provider ollama --model qwen2.5-coder:3b --limit 5
    python -m eval.agent_comparison run --provider gemini --repeats 3 --max-usd 1.50
    python -m eval.agent_comparison report eval/results/comparison/gemini_gemini-3.6-flash.jsonl

A Gemini run costs money. --max-usd is a hard limit: the run stops before the next diagnosis once the tokens used so
far, thinking tokens included, are worth that much. Results are appended to a file as they arrive, so a stopped run
goes on where it left off. A call the service refuses (no credit left, rate limit, outage) also stops the run and is kept
in a separate .errors file, because it says nothing about either version.

Both versions run through the real nodes in worker/app/agent/nodes.py. Two things are replaced, the same way for both:
the retrieved context comes from the case instead of pgvector, and the circuit breaker tool answers from the case
instead of Postgres. The multi-agent version still has to decide to call that tool.
"""
import argparse
import asyncio
import json
import os
import random
import re
import statistics
import time
from collections import Counter, defaultdict
from math import comb, sqrt
from pathlib import Path

# importing the nodes builds a database engine and a Gemini client, so these have to look valid. Nothing connects
for _name, _value in {
    "DATABASE_URL": "postgresql+asyncpg://eval:eval@localhost:5432/eval",
    "DATABASE_URL_SYNC": "postgresql://eval:eval@localhost:5432/eval",
    "DATA_WAREHOUSE_URL": "postgresql://eval:eval@localhost:5432/eval",
}.items():
    os.environ.setdefault(_name, _value)

from langchain_core.callbacks import BaseCallbackHandler  # noqa: E402

from eval.comparison_cases import COMPARISON_CASES, PIPELINE_ID, RUN_ID, ComparisonCase  # noqa: E402
from worker.app.agent import nodes  # noqa: E402
from worker.app.agent.state import (  # noqa: E402
    RetrievedChunk,
    classification_sentinel,
    log_analysis_sentinel,
    recovery_plan_sentinel,
)
from worker.app.agent.usage import node_from_tags  # noqa: E402

RESULTS_DIR = Path(__file__).resolve().parent / "results" / "comparison"
ARMS = ("multi", "single")

# US dollars per million tokens (input, output). Thinking tokens are billed as output.
# Gemini 3.6 Flash is half this price until 2026-12-31
PRICES = {"gemini-3.6-flash": (1.50, 7.50)}


class Meter(BaseCallbackHandler):
    """Records every model call: which node made it, its tokens and how long it took."""

    def __init__(self):
        self.calls = []
        self._started = {}

    def on_chat_model_start(self, serialized, messages, *, run_id, **kwargs):
        self._started[run_id] = time.perf_counter()

    def on_llm_end(self, response, *, run_id, tags=None, **kwargs):
        usage = {}
        for generations in response.generations:
            for generation in generations:
                usage = getattr(getattr(generation, "message", None), "usage_metadata", None) or usage
        input_tokens = usage.get("input_tokens", 0)
        self.calls.append({
            "node": node_from_tags(tags),
            "seconds": round(time.perf_counter() - self._started.pop(run_id), 3),
            "input_tokens": input_tokens,
            # taken from the total, so thinking tokens are counted whichever field the client puts them in
            "output_tokens": max(usage.get("total_tokens", 0) - input_tokens, usage.get("output_tokens", 0)),
        })

    def on_llm_error(self, error, *, run_id, tags=None, **kwargs):
        started = self._started.pop(run_id, None)
        self.calls.append({
            "node": node_from_tags(tags),
            "seconds": round(time.perf_counter() - started, 3) if started else 0.0,
            "input_tokens": 0,
            "output_tokens": 0,
            "error": f"{type(error).__name__}: {str(error)[:300]}",
        })


class BreakerFromCase:
    """Stands in for the get_circuit_breaker_state tool when it runs. The model still sees the real tool's schema."""

    def __init__(self, text):
        self.text = text
        self.called = 0

    async def ainvoke(self, args):
        self.called += 1
        if args.get("pipeline_id") != PIPELINE_ID:
            return f"No circuit breaker record exists yet for pipeline_id={args.get('pipeline_id')} (no prior failures recorded for it)."
        return self.text


class CaseChains:
    """The nodes read their chains from the module. Diagnoses run at the same time, so the per-case parts (the meter
    and the breaker) are looked up through the task that is running instead of being set on the module."""

    def __init__(self):
        self.current = {}

    def set(self, meter, breaker):
        self.current[asyncio.current_task()] = (meter, breaker)

    def clear(self):
        self.current.pop(asyncio.current_task(), None)

    def meter(self):
        return self.current[asyncio.current_task()][0]

    def breaker(self):
        return self.current[asyncio.current_task()][1]


class RoutedChain:
    def __init__(self, chain, routes):
        self._chain, self._routes = chain, routes

    async def ainvoke(self, inputs):
        return await self._chain.ainvoke(inputs, config={"callbacks": [self._routes.meter()]})


class RoutedBreaker:
    def __init__(self, routes):
        self._routes = routes

    async def ainvoke(self, args):
        return await self._routes.breaker().ainvoke(args)


def install(llm) -> CaseChains:
    """Point the real nodes at this model."""
    routes = CaseChains()
    for name, chain in nodes.build_chains(llm).items():
        setattr(nodes, name, RoutedChain(chain, routes))
    nodes.get_circuit_breaker_state = RoutedBreaker(routes)
    return routes


def initial_state(case: ComparisonCase) -> dict:
    return {
        "run_id": RUN_ID,
        "pipeline_id": PIPELINE_ID,
        "tenant_id": 3,
        "error_type": case.error_type,
        "error_message": case.error_message,
        "run_context_json": case.run_context_json(),
        "log_analysis": None,
        "classification": None,
        "retrieved_context": [RetrievedChunk(**vars(c)) for c in case.retrieved_context],
        "recovery_plan": None,
    }


async def diagnose(arm: str, case: ComparisonCase, routes: CaseChains) -> dict:
    meter, breaker = Meter(), BreakerFromCase(case.breaker)
    routes.set(meter, breaker)
    state = initial_state(case)
    started = time.perf_counter()
    try:
        if arm == "multi":
            for node in (nodes.log_analysis_node, nodes.classification_node, nodes.recovery_planning_node):
                state.update(await node(state))
        else:
            state.update(await nodes.single_agent_node(state))
    finally:
        routes.clear()
    seconds = time.perf_counter() - started

    # a node that fails returns its sentinel and the diagnosis goes on, so failures have to be looked for
    degraded = [
        name for name, value, sentinel in (
            ("log_analysis", state["log_analysis"], log_analysis_sentinel(case.error_type, case.error_message)),
            ("classification", state["classification"], classification_sentinel()),
            ("recovery_plan", state["recovery_plan"], recovery_plan_sentinel()),
        ) if value == sentinel
    ]
    return {
        "case": case.id,
        "group": case.group,
        "arm": arm,
        "classification": state["classification"].failure_classification,
        "confidence": state["classification"].confidence,
        "action": state["recovery_plan"].recommended_action,
        "explanation": state["recovery_plan"].explanation,
        "seconds": round(seconds, 3),
        "breaker_checked": breaker.called > 0,
        "degraded": degraded,
        "calls": meter.calls,
    }


def cost(record, prices) -> float:
    price_in, price_out = prices
    return sum(c["input_tokens"] * price_in + c["output_tokens"] * price_out for c in record["calls"]) / 1e6


def make_llm(provider, model):
    if provider == "ollama":
        from langchain_ollama import ChatOllama  # not in requirements.txt: only this evaluation uses it

        return ChatOllama(model=model, temperature=0, num_ctx=6144, num_predict=900)
    return nodes.ChatGoogleGenerativeAI(model=model, google_api_key=nodes.GOOGLE_API_KEY, temperature=0)


async def run(args):
    cases = COMPARISON_CASES
    if args.limit:
        # the same mix of groups every time, so a short run is not only the easy cases
        cases = random.Random(0).sample(cases, args.limit)
    prices = PRICES.get(args.model, (0.0, 0.0))
    if args.provider == "gemini" and args.model not in PRICES:
        raise SystemExit(f"no price for {args.model} in PRICES, so --max-usd could not be enforced")

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = Path(args.out) if args.out else RESULTS_DIR / f"{args.provider}_{re.sub(r'[^A-Za-z0-9.-]', '-', args.model)}.jsonl"
    done = load(out) if out.exists() else []
    finished = {(r["case"], r["arm"], r["repeat"]) for r in done}
    errors = out.with_suffix(".errors.jsonl")
    spent = sum(cost(r, prices) for r in done + (load(errors) if errors.exists() else []))
    routes = install(make_llm(args.provider, args.model))

    todo = [(repeat, case, arm) for repeat in range(args.repeats) for case in cases for arm in ARMS
            if (case.id, arm, repeat) not in finished]
    random.Random(1).shuffle(todo)  # so neither version always runs first, or while the service is slower
    todo.sort(key=lambda t: t[0])
    print(f"{len(todo)} diagnoses to run, {len(finished)} already in {out.name}, ${spent:.4f} spent so far")

    gate = asyncio.Semaphore(args.concurrency)
    stopped = False

    async def one(repeat, case, arm):
        nonlocal spent, stopped
        async with gate:
            if stopped or spent >= args.max_usd > 0:
                stopped = True
                return
            record = {**await diagnose(arm, case, routes), "repeat": repeat, "model": args.model}
            spent += cost(record, prices)
            refused = [c["error"] for c in record["calls"] if "error" in c]
            if refused:
                # the nodes turn this into a sentinel answer, which would be scored as a wrong diagnosis
                stopped = True
                print(f"  the service refused a call for {case.id}, so the run stops: {refused[0]}", flush=True)
            with (errors if refused else out).open("a", encoding="utf-8") as f:
                f.write(json.dumps(record) + "\n")
            if refused:
                return
            ok = "ok " if is_right(record, "both") else "   "
            print(f"  {ok} {arm:6} {case.id:52} {record['classification']}/{record['action']} {record['seconds']}s ${spent:.4f}", flush=True)

    await asyncio.gather(*(one(*t) for t in todo))
    if stopped:
        print(f"stopped early, ${spent:.4f} spent, limit ${args.max_usd}")
    if out.exists():
        print_report(load(out), prices)


# ---- scoring ----

_BY_ID = {c.id: c for c in COMPARISON_CASES}


def load(path) -> list[dict]:
    return [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]


def is_right(record, what, lenient=False) -> bool:
    case = _BY_ID[record["case"]]
    classes = {case.gold_classification} | ({case.alternate_classification} if lenient else set())
    actions = {case.gold_action} | ({case.alternate_action} if lenient else set())
    category, action = record["classification"] in classes, record["action"] in actions
    return {"classification": category, "action": action, "both": category and action}[what]


def wilson(k, n, z=1.96):
    if n == 0:
        return (0.0, 1.0)
    p, d = k / n, 1 + z * z / n
    mid, half = p + z * z / (2 * n), z * sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (max(0.0, (mid - half) / d), min(1.0, (mid + half) / d))


def sign_test(wins, losses) -> float:
    """Two-sided exact p-value (McNemar's exact test when the pairs are right or wrong)."""
    n = wins + losses
    return min(1.0, 2 * sum(comb(n, k) for k in range(min(wins, losses) + 1)) / 2**n) if n else 1.0


def bootstrap(differences, rounds=5000):
    rng = random.Random(0)
    means = sorted(statistics.mean(rng.choices(differences, k=len(differences))) for _ in range(rounds))
    return means[int(0.025 * rounds)], means[int(0.975 * rounds)]


def summarize(records, prices) -> dict:
    """Everything the report prints. Only cases both versions finished, in the same repeat, are compared."""
    by_key = {(r["case"], r["repeat"], r["arm"]): r for r in records}
    pairs = [(by_key[(c, n, "multi")], by_key[(c, n, "single")]) for c, n, arm in by_key
             if arm == "multi" and (c, n, "single") in by_key]
    if not pairs:
        return {"pairs": 0}
    out = {"pairs": len(pairs), "cases": len({m["case"] for m, _ in pairs}), "arms": {}, "paired": {}}

    for index, arm in enumerate(ARMS):
        rows = [p[index] for p in pairs]
        answers = defaultdict(list)
        for r in rows:
            answers[r["case"]].append((r["classification"], r["action"]))
        repeated = [a for a in answers.values() if len(a) > 1]
        times = sorted(r["seconds"] for r in rows)
        right = sum(is_right(r, "both") for r in rows)
        out["arms"][arm] = {
            "classification": sum(is_right(r, "classification") for r in rows) / len(rows),
            "action": sum(is_right(r, "action") for r in rows) / len(rows),
            "action_lenient": sum(is_right(r, "action", lenient=True) for r in rows) / len(rows),
            "both": right / len(rows),
            "both_interval": wilson(right, len(rows)),
            "median_seconds": statistics.median(times),
            "p95_seconds": times[min(len(times) - 1, int(0.95 * len(times)))],
            "calls": statistics.mean(len(r["calls"]) for r in rows),
            "input_tokens": statistics.mean(sum(c["input_tokens"] for c in r["calls"]) for r in rows),
            "output_tokens": statistics.mean(sum(c["output_tokens"] for c in r["calls"]) for r in rows),
            "usd": statistics.mean(cost(r, prices) for r in rows),
            "degraded": sum(bool(r["degraded"]) for r in rows) / len(rows),
            "same_answer_every_repeat": sum(len(set(a)) == 1 for a in repeated) / len(repeated) if repeated else None,
            "by_group": {
                g: sum(is_right(r, "action") for r in rows if r["group"] == g) / n
                for g, n in Counter(r["group"] for r in rows).items()
            },
        }

    # repeats of a case are not independent, so each case counts once, by its average over the repeats
    for what in ("classification", "action", "both"):
        per_case = defaultdict(list)
        for multi, single in pairs:
            per_case[multi["case"]].append(is_right(single, what) - is_right(multi, what))
        differences = [statistics.mean(d) for d in per_case.values()]
        wins, losses = sum(d > 0 for d in differences), sum(d < 0 for d in differences)
        out["paired"][what] = {
            "single_minus_multi": statistics.mean(differences),
            "interval": bootstrap(differences),
            "cases_single_better": wins,
            "cases_multi_better": losses,
            "p": sign_test(wins, losses),
        }
    return out


def print_report(records, prices):
    s = summarize(records, prices)
    if not s["pairs"]:
        print("no case has been run by both versions yet")
        return
    print(f"\n{s['pairs']} pairs over {s['cases']} cases\n\n{'':28}{'multi':>12}{'single':>12}")
    for key in ("classification", "action", "action_lenient", "both", "degraded", "same_answer_every_repeat",
                "median_seconds", "p95_seconds", "calls", "input_tokens", "output_tokens", "usd"):
        a, b = (s["arms"][arm][key] for arm in ARMS)
        if a is not None:
            print(f"{key:28}{a:12.4f}{b:12.4f}")
    for group in s["arms"]["multi"]["by_group"]:
        print(f"action, {group:20}{s['arms']['multi']['by_group'][group]:12.3f}{s['arms']['single']['by_group'][group]:12.3f}")
    print()
    for what, p in s["paired"].items():
        low, high = p["interval"]
        print(f"{what:15} single minus multi {p['single_minus_multi']:+.3f} [{low:+.3f}, {high:+.3f}], "
              f"single better on {p['cases_single_better']} cases, multi on {p['cases_multi_better']}, p={p['p']:.3f}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run")
    r.add_argument("--provider", choices=("gemini", "ollama"), required=True)
    r.add_argument("--model", default=None)
    r.add_argument("--repeats", type=int, default=1)
    r.add_argument("--limit", type=int, default=0, help="a fixed random sample of this many cases")
    r.add_argument("--concurrency", type=int, default=None)
    r.add_argument("--max-usd", type=float, default=0.25)
    r.add_argument("--out")
    p = sub.add_parser("report")
    p.add_argument("path")
    args = parser.parse_args()
    if args.command == "report":
        records = load(args.path)
        print_report(records, PRICES.get(records[0]["model"], (0.0, 0.0)))
        return
    args.model = args.model or (nodes.GEMINI_MODEL if args.provider == "gemini" else "qwen2.5-coder:7b")
    args.concurrency = args.concurrency or (4 if args.provider == "gemini" else 1)
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
