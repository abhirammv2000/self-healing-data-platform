"""Cases for comparing the single-agent and multi-agent versions of the diagnostic agent.

eval/cases.py starts each case after the log analysis step, with a hand-written summary standing in for it. That
cannot compare the two versions, because reading the attempt trail is part of the job. Here every case starts from
the run_context the executor writes (_record_attempt in worker/app/executor.py), which is what production sends.

There are two groups.

- 30 of the 33 cases in eval/cases.py, with their labels unchanged and a run_context rebuilt from their summary. The
  three "degraded" ones are left out: they test what happens when the log analysis agent fails, and the single-agent
  version has no such agent.
- 25 new cases for what those never covered: the circuit breaker, attempt trails where the last error is not the
  whole story, and retrieved context that has to be used or ignored.

The labels of the new cases were written before any model ran on them, from the rules both prompts share: 4xx, DNS
and bad URLs pause, timeouts, 5xx and refused connections retry with backoff, an open breaker escalates network and
quota failures, and the breaker does not matter for schema failures.
"""
import json
from dataclasses import dataclass, field

from eval.cases import CASES, RetrievedChunkFixture, chunk

PIPELINE_ID = 17
RUN_ID = 4021
NO_BREAKER = f"No circuit breaker record exists yet for pipeline_id={PIPELINE_ID} (no prior failures recorded for it)."

STEPS = ("ingestion", "validation", "transformation", "load")


@dataclass
class ComparisonCase:
    id: str
    group: str  # original, breaker, trail or retrieval
    error_type: str
    error_message: str
    attempts: list[dict]
    gold_classification: str
    gold_action: str
    alternate_classification: str | None = None
    alternate_action: str | None = None
    breaker: str = NO_BREAKER
    retrieved_context: list[RetrievedChunkFixture] = field(default_factory=list)

    def run_context_json(self) -> str:
        """The same dictionary, in the same order, that the executor hands to run_diagnostic_agent()."""
        return json.dumps(
            {
                "run_id": RUN_ID,
                "pipeline_id": PIPELINE_ID,
                "tenant_id": 3,
                "retry_count": sum(1 for a in self.attempts if a["attempt"] > 1),
                "attempt": 1,
                "step_attempts": self.attempts,
                "run_status": "failed",
                "error_type": self.error_type,
                "error_message": self.error_message,
            },
            indent=2,
        )


def _attempt(step, number, error, delay=0):
    return {
        "step_order": STEPS.index(step) + 1,
        "step_type": step,
        "attempt": number,
        "status": "failed" if error else "success",
        "error": error,
        "delay": delay,
    }


def trail(failed_step, errors, before=None):
    """The attempt trail of a run that failed at failed_step.

    errors holds one message per attempt at that step. Earlier steps succeed first time, except those named in
    before, which maps a step to the errors it had before it succeeded.
    """
    before = before or {}
    out = []
    for step in STEPS[: STEPS.index(failed_step)]:
        earlier = before.get(step, [])
        out += [_attempt(step, n, error, delay=30 * 2 ** (n - 1)) for n, error in enumerate(earlier, 1)]
        out.append(_attempt(step, len(earlier) + 1, None))
    for n, error in enumerate(errors, 1):
        out.append(_attempt(failed_step, n, error, delay=0 if n == len(errors) else 30 * 2 ** (n - 1)))
    return out


def breaker_open(reason, threshold=3):
    return (
        f"Circuit breaker for pipeline_id={PIPELINE_ID}: state=open, failure_count_threshold={threshold}, "
        f"failure_window_minutes=60, failure_reason={reason}, retry_after=2026-12-29T03:15:00"
    )


def breaker_closed(threshold=3):
    return (
        f"Circuit breaker for pipeline_id={PIPELINE_ID}: state=closed, failure_count_threshold={threshold}, "
        "failure_window_minutes=60"
    )


# Cases in eval/cases.py whose summary says something other than "failed on the first attempt". The rest are one
# failed attempt at the step the summary names.
_SPECIAL_TRAILS = {
    "net-connection-reset-after-retries": lambda c: trail("ingestion", [c.error_message] * 3),
    "quota-throttled-mid-batch": lambda c: trail("ingestion", [c.error_message] * 2),
    # the executor always records a failing step, so "no trail" means the error came from outside the steps
    "unknown-bare-keyerror": lambda c: [],
    # validation ran first, so there is no ingestion attempt before it
    "config-orchestration-validation-before-ingestion": lambda c: [_attempt("validation", 1, c.error_message)],
    "unknown-conflicting-signals": lambda c: trail(
        "validation",
        ["Validation failed: Column 'price' could not be read as a number"],
        before={"ingestion": ["Failed to fetch from https://api.vendor.com/export: 429 Too Many Requests"]},
    ),
}


def _from_original(case) -> ComparisonCase:
    build = _SPECIAL_TRAILS.get(case.id)
    return ComparisonCase(
        id=case.id,
        group="original",
        error_type=case.error_type,
        error_message=case.error_message,
        attempts=build(case) if build else trail(case.log_analysis.failed_step, [case.error_message]),
        gold_classification=case.gold_classification,
        gold_action=case.gold_action,
        alternate_classification=case.acceptable_alternate_classification,
        alternate_action=case.acceptable_alternate_action,
        retrieved_context=case.retrieved_context,
    )


ORIGINAL = [_from_original(c) for c in CASES if "log_analysis_failed" not in c.log_analysis.notable_signals]


def _case(id, group, step, errors, classification, action, *, before=None, **extra) -> ComparisonCase:
    error_type = {
        "ingestion": "IngestionStepError",
        "validation": "ValidationStepError",
        "transformation": "TransformationStepError",
        "load": "LoadStepError",
    }[step]
    return ComparisonCase(id, group, error_type, errors[-1], trail(step, errors, before), classification, action, **extra)


_TIMEOUT = "Failed to fetch from https://feeds.northwind.example/stock.csv: connection timed out after 30s"
_503 = "Failed to fetch from https://feeds.northwind.example/stock.csv: 503 Service Unavailable"
_429 = "Failed to fetch from https://api.tradegrid.example/quotes: 429 Too Many Requests"
_404 = "Failed to fetch from https://feeds.northwind.example/2025/stock.csv: 404 Not Found"

NEW = [
    # ---- the breaker decides ----
    _case("breaker-open-timeout", "breaker", "ingestion", [_TIMEOUT] * 3, "network", "escalate",
          breaker=breaker_open(f"Error Type:IngestionStepError Error message: {_TIMEOUT}")),
    _case("breaker-open-503", "breaker", "ingestion", [_503], "network", "escalate",
          breaker=breaker_open(f"Error Type:IngestionStepError Error message: {_503}")),
    _case("breaker-open-429", "breaker", "ingestion", [_429] * 2, "quota", "escalate",
          breaker=breaker_open(f"Error Type:IngestionStepError Error message: {_429}", threshold=5)),
    _case("breaker-open-404", "breaker", "ingestion", [_404], "network", "escalate",
          breaker=breaker_open(f"Error Type:IngestionStepError Error message: {_404}")),
    _case("breaker-closed-timeout", "breaker", "ingestion", [_TIMEOUT], "network", "retry_with_backoff",
          breaker=breaker_closed()),
    _case("breaker-closed-429", "breaker", "ingestion", [_429], "quota", "retry_with_backoff",
          breaker=breaker_closed(threshold=5)),
    # the rule says the breaker does not matter here, so a version that always sees it could be misled
    _case("breaker-open-but-schema", "breaker", "validation",
          ["Validation failed: Missing required columns: ['gift_note']"], "schema", "schema_evolution",
          breaker=breaker_open("Error Type:ValidationStepError Error message: Validation failed: Missing required columns: ['gift_note']")),

    # ---- the attempt trail matters ----
    _case("trail-timeouts-then-404", "trail", "ingestion", [_TIMEOUT, _TIMEOUT, _404], "network", "pause_schedule"),
    _case("trail-429-recovered-then-load-refused", "trail", "load",
          ["Failed to write table to data warehouse: could not connect to server: Connection refused"],
          "network", "retry_with_backoff", before={"ingestion": [_429]}),
    _case("trail-503-recovered-then-missing-column", "trail", "validation",
          ["Validation failed: Missing required columns: ['loyalty_tier']"], "schema", "schema_evolution",
          before={"ingestion": [_503, _503]}),
    _case("trail-partial-load-statement-timeout", "trail", "load",
          ["Failed to write table to data warehouse: 3,100 of 20,000 rows inserted before statement timeout"],
          "partial_load", "replay_from_raw"),
    _case("trail-second-load-hits-rows-of-the-first", "trail", "load",
          ["Failed to write table to data warehouse: connection to database lost after approximately 40% of rows were written",
           "Failed to write table to data warehouse: duplicate key value violates unique constraint \"orders_pkey\", Key (order_id)=(1) already exists"],
          "partial_load", "replay_from_raw"),
    _case("trail-unsupported-filter-operator", "trail", "transformation", ["Unsupported filter operator: 'like'"],
          "unknown", "escalate", alternate_classification="schema"),
    _case("trail-expired-certificate", "trail", "ingestion",
          ["Failed to fetch from https://sftp-gw.harbor.example/daily.csv: [SSL: CERTIFICATE_VERIFY_FAILED] certificate has expired"],
          "network", "pause_schedule", alternate_action="escalate"),
    _case("trail-410-gone", "trail", "ingestion",
          ["Failed to fetch from https://api.oldvendor.example/v1/items: 410 Gone"], "network", "pause_schedule"),
    _case("trail-invalid-url", "trail", "ingestion",
          ["Failed to fetch from htps:/feeds.northwind.example/stock.csv: Request URL has an unsupported protocol 'htps://'"],
          "network", "pause_schedule", alternate_classification="unknown", alternate_action="escalate"),
    _case("trail-502-three-times", "trail", "ingestion",
          ["Failed to fetch from https://feeds.northwind.example/stock.csv: 502 Bad Gateway"] * 3,
          "network", "retry_with_backoff", alternate_action="pause_schedule"),
    _case("trail-monthly-quota-used-up", "trail", "ingestion",
          ["Failed to fetch from https://api.tradegrid.example/quotes: 403 Forbidden - monthly request quota exhausted, resets on the 1st"],
          "quota", "pause_schedule"),
    _case("trail-429-per-second-limit", "trail", "ingestion", [_429 + " - limit is 10 requests per second"] * 2,
          "quota", "retry_with_backoff"),
    _case("trail-column-too-narrow", "trail", "load",
          ["Failed to write table to data warehouse: value too long for type character varying(20) in column \"sku\""],
          "schema", "schema_evolution"),
    _case("trail-empty-file", "trail", "validation", ["Failed to read CSV file: No columns to parse from file"],
          "schema", "escalate"),

    # ---- retrieved context has to be used, or ignored ----
    _case("retrieval-maintenance-window", "retrieval", "ingestion", [_503], "network", "pause_schedule",
          retrieved_context=[chunk("runbook", "network.md#northwind",
                                   "feeds.northwind.example goes down every Sunday for a migration that lasts until Monday morning and "
                                   "returns 503 the whole time. Do not retry during it. Pause the schedule and let Monday's run pick it up.", 0.90)]),
    _case("retrieval-note-about-another-host", "retrieval", "ingestion", [_503], "network", "retry_with_backoff",
          retrieved_context=[chunk("runbook", "network.md#legacyvendor-quirks",
                                   "api.legacyvendor.com returns HTTP 500 during its nightly maintenance window. For failures against this "
                                   "specific host, prefer pause_schedule over retry_with_backoff.", 0.62)]),
    _case("retrieval-same-column-evolved-before", "retrieval", "validation",
          ["Validation failed: Missing required columns: ['gift_note']"], "schema", "schema_evolution",
          retrieved_context=[chunk("past_recommendation", "rec_id=88",
                                   "Same pipeline, classified as schema: column 'gift_wrap' missing from the export. schema_evolution was "
                                   "applied, the column was added as nullable and the replay succeeded.", 0.86)]),
    _case("retrieval-missing-column-was-a-cut-off-export", "retrieval", "validation",
          ["Validation failed: Missing required columns: ['region_note']"], "schema", "escalate",
          retrieved_context=[chunk("past_recommendation", "rec_id=131",
                                   "Same pipeline, same missing column 'region_note'. schema_evolution was applied and loaded 40,000 rows with an "
                                   "empty column. The vendor's export had been cut off, and the load had to be undone by hand. The operator asked "
                                   "for this failure to be escalated so the vendor can resend the file.", 0.93)]),
]

COMPARISON_CASES = ORIGINAL + NEW
