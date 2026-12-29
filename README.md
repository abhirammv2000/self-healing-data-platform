# Self-Healing Data Pipeline Platform

[![CI](https://github.com/abhirammv2000/self-healing-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/abhirammv2000/self-healing-data-platform/actions/workflows/ci.yml)

A multi-tenant platform that runs data pipelines. When a run fails, an LLM agent works out why and recommends what to do next. A person decides whether to apply it.

"Self-healing" here means automatic things: retries with backoff, circuit breakers that stop a failing pipeline from running again and again and try it again after a wait, and recovery of runs that the queue or a worker lost. The agent only diagnoses and recommends. It never runs a fix by itself. That is on purpose.

This was a group project. Anirudh Kakati wrote most of the control plane, the worker and the diagnostic agent. Abhiram M V added the agent's tool calling, the AWS EKS setup (Terraform and Helm), the observability and SLO alerts, the unit tests, CI and the evaluation harness.

## How it works

```
 client --> control plane (FastAPI) --> Postgres <-- worker (queue consumer)
                    |                                    |
                    +------ run_id on a Redis queue -----+
                                                         |
                          failed run --> diagnostic agent (LangGraph + RAG)
                                                         |
                                                 recommendation (status: pending)
```

- **Control plane:** a REST API for tenants, pipelines, steps, schedules and runs. It creates runs and puts their ids on a Redis queue.
- **Worker:** takes runs off the queue, runs the steps with retries, and checks the circuit breaker. On SIGTERM it finishes the run it has and exits. It writes a record of every run and sends a webhook when the run ends. Every worker also runs a reaper that recovers lost runs, and a scheduler that starts runs on cron schedules ([docs/RELIABILITY.md](docs/RELIABILITY.md)).
- **Diagnostic agent:** when a run fails, a LangGraph graph reads the failure, classifies it, finds related runbook sections and past incidents in pgvector, and writes a recommended action.
- **Tenancy and auth:** every query is scoped to a tenant. An admin secret creates tenants, and each tenant gets hashed API keys.

More detail is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## What has been tested

- **275 unit tests**, run in CI on every push with a `ruff` lint check. They need no database, Redis or API key.
- **60 integration tests** on a real Postgres and Redis, also run in CI, 12 of them end to end (the real API and worker as separate programs, driven over HTTP). They kill a worker process mid-run, stop one with SIGTERM and check it finishes its run, take Redis away, run 40 runs on 6 workers, and check that a run is never lost or run twice, a worker that lost its lease cannot overwrite the one that took over, a pipeline runs one run at a time, a circuit breaker recovers and a schedule fires once. Before and after results, throughput with 1 to 8 workers, and what is still not guaranteed are in [docs/RELIABILITY.md](docs/RELIABILITY.md).
- **Production hardening**, checked on a local Kubernetes cluster: startup checks on the configuration, `/ready` and `/health`, a worker that finishes its run on SIGTERM, a time limit on the model, a block on pipeline sources and webhooks that point at private addresses, non-root images, and a migration Job in the chart. What was wrong, how each was checked and what is still missing are in [docs/PRODUCTION.md](docs/PRODUCTION.md).
- **A 33-case evaluation** of the agent, using hand-labeled failures and live Gemini calls: 90.9% classification accuracy and 84.8% recommended-action accuracy. The inputs to the later graph steps are hand-written stand-ins, and one weak spot is documented. See [docs/EVALUATION.md](docs/EVALUATION.md).
- **One agent against several.** I built a version that makes one model call instead of four and ran both on 55 labelled failures. The single call chose the right action 85.5% of the time against 87.3%, a difference too small to tell from chance, in 6.4 s instead of 17.0 s and for 56% less. The details are in [docs/SINGLE_VS_MULTI_AGENT.md](docs/SINGLE_VS_MULTI_AGENT.md).
- **3 SLOs** with burn-rate alerts, Alertmanager, a Grafana dashboard and a runbook for each alert. The alert rules have unit tests that run in CI. The thresholds have not been tuned on real traffic. See [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md) and [docs/SLOs.md](docs/SLOs.md).
- **A real AWS EKS deployment:** Terraform builds the VPC, EKS, RDS, ElastiCache and ECR. Helm installs the control plane and worker. I ran a pipeline through it, then tore everything down and checked the AWS console for leftovers. Nothing runs by default. The steps to bring it back are in [helm/shdp/README.md](helm/shdp/README.md).

## Quick start

You need Python 3.12 or newer, Docker and a Gemini API key.

```bash
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                                   # fill in the values
docker compose up -d                                   # Postgres and Redis
alembic upgrade head
python -m worker.app.agent.index_runbooks              # loads the runbooks for RAG

uvicorn control_plane.app.main:app --reload            # API docs at http://localhost:8000/docs
python -m worker.app.main                              # worker, in a second terminal
```

Run the tests with `pip install -r requirements-dev.txt` and `pytest tests`, and lint with `ruff check .`. All commands run from the project root. More setup detail is in [docs/SETUP.md](docs/SETUP.md).

## Operator console

`console/` is a React and TypeScript app for the person who decides what the agent recommended. It shows the failed runs waiting for a decision, with the failure, the run's error and the agent's reasoning, and says what Apply will do before you press it: start a new run, pause the schedule, or only record the decision. It also lists pipelines with their circuit breaker state and the latest runs, and refreshes every 5 seconds.

```bash
cd console
npm install
npm run dev          # http://localhost:5173, calls the control plane on localhost:8000
npm test             # 8 tests
```

Sign in with a tenant id and one of its API keys. The key is kept in the tab's session storage and sent as `X-API-Key`. The control plane has no CORS setup, so the dev server forwards `/api` to it; set `API_TARGET` if it is not on `localhost:8000`.

Checked against the real control plane and worker in Docker. With no model key the agent fell back to `escalate` for both failed runs, which is its designed fallback, so I added one `retry_with_backoff` recommendation by hand. Applying it started a new run with the idempotency key `recommendation-3`, and when two tabs decided the same recommendation the second was refused with "this recommendation is already dismissed" and said so on screen.

## Layout

```
console/         React and TypeScript operator console
control_plane/   FastAPI API: models, routes, schemas, services
worker/          queue consumer, step handlers and the diagnostic agent (worker/app/agent)
shared/          database, Redis, config, embeddings, webhooks, observability
alembic/         migrations
eval/            the 33-case agent evaluation
infra/aws/       Terraform for the EKS deployment
helm/shdp/       Helm chart
observability/   Prometheus rules, Alertmanager, Grafana
docs/            architecture, setup, reliability, evaluation, SLOs, runbooks
```

## Limits

- The agent only recommends. A fix runs only after a person marks the recommendation applied (`PUT /tenants/{tenant_id}/recommendations/{rec_id}` with `{"status": "applied"}`). Approving a retry starts a new run, approving `pause_schedule` pauses the schedule, and approving `schema_evolution`, `replay_from_raw` or `escalate` only records the decision, because those change data or need judgement. A decision is final, and approving the same recommendation twice cannot start two runs.
- Run execution is at least once. A run whose worker died is run again from its first step, and a worker that was only paused cannot change the run afterwards but can still finish a step it had started. A pipeline runs one run at a time, so a slow pipeline on a fast schedule builds a backlog. The details are in [docs/RELIABILITY.md](docs/RELIABILITY.md). All of it was tested on one machine, not on the AWS deployment.
- The evaluation is small. It also found a real problem: the agent tends to pick `schema_evolution` for data quality issues. The roadmap in [docs/ROADMAP.md](docs/ROADMAP.md) lists this and the other next steps.
- The step handlers cannot yet produce the `partial_load` failure type in real runs, only in the evaluation cases.
- Gemini is the model provider because the project first planned to run on GCP. It was never changed.
