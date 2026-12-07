# durable-agent-kernel

**Crash-resumable durable batch execution kernel for fallible AI agent pipelines.**

`durable-agent-kernel` replaces brittle cron loops and silent partial failures with immutable `RunRevision` manifests, fencing-token lease heartbeats, `CANARY -> SCALED -> PAUSED` lane throttling with `HALF_OPEN` recovery, strict phase reconciliation, recursive secret redaction, and atomic publication intents with destination readback on Python 3.11+ using only `pydantic` and `sqlalchemy`.

[![CI](https://github.com/MarkLernReBar/durable-agent-kernel/actions/workflows/ci.yml/badge.svg)](https://github.com/MarkLernReBar/durable-agent-kernel/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)
![Tests: 104 passed](https://img.shields.io/badge/tests-104%20passed-brightgreen)
![Dependencies: pydantic + sqlalchemy](https://img.shields.io/badge/deps-pydantic%20%2B%20sqlalchemy-blue)
[![License: MIT](https://img.shields.io/badge/license-MIT-lightgrey)](LICENSE)

## Why standard approaches break

| Failure mode | What naive setups do | What durable-agent-kernel guarantees mechanically |
| --- | --- | --- |
| Worker crashes or hangs mid-batch | Hold queue state in process memory and drop in-flight work or restart the whole batch from row 0. | `SqlExecutionRepository` stores every `WorkItem`, `WorkAttempt`, lease expiry, and budget reservation in SQLite or PostgreSQL. `ExecutionSupervisor.reconcile` expires stale leases and returns unfinished items to `RETRY_WAIT` or `PENDING` so another worker resumes cleanly. |
| Zombie worker commits after lease takeover | Update the result row by item ID alone. A slow worker that wakes up after timeout overwrites fresh output or inserts duplicate results. | Every claim increments a monotonic `fencing_token`. `SqlExecutionRepository.commit_attempt` verifies active attempt identity, token equality, and lease validity inside one SQL transaction, raising `StaleAttemptCommit` on expired or superseded workers while keeping `duplicate_result_count` at 0. |
| Provider outage or runaway batch spend | Hammer failing APIs at full concurrency until the account hits rate limits or blows past budget ceilings. | `LaneController` starts each lane in `CANARY` mode, promotes to `SCALED` only after healthy completions, steps down concurrency on backpressure codes, and trips to `PAUSED` (`CircuitState.OPEN`, concurrency 0) on fatal codes or repeated failures. `ExecutionSupervisor` reopens into `HALF_OPEN` after cooldown. `BudgetLedger` and `SqlExecutionRepository` reserve cents before work starts and reject claims with `BudgetExceeded` at total, phase, or provider ceilings. |
| Silent partial completion or drifted code | Treat a zero-exit worker loop as success even when rows stayed pending, outputs contain `"unknown"`, or a worker ran stale code. | `ExecutionScheduler` blocks with `revision_mismatch` if runtime `code_revision` differs from the immutable `RunRevision`. `PhaseReconciler.evaluate` computes a persisted `PhaseGateReport` solely from committed ledger rows, blocking on count mismatches, missing required fields, forbidden placeholder values, quarantine ceilings, or any remaining active attempts, leases, or budget reservations. |
| Secret leaks and unverified destination writes | Pass raw API keys into worker configs where tracebacks write them to logs, and treat an HTTP 200 write as complete. | `EnvironmentSecretResolver` binds opaque `credential_ref` identifiers to `ResolvedSecret` wrappers with masked `repr`. `Redactor.protect` scrubs Bearer tokens, URL credentials, sensitive keys, and active secret strings before `AuditStore.append` writes to SQL. `ProjectionBuilder` hashes artifacts atomically via `os.replace`, and `ManualReleaseGuard` transitions `INTENT -> WRITING -> VERIFYING -> COMPLETED` with write-lease heartbeats and mandatory destination readback verification. |

## Verify in 30 seconds

Run the offline demo and the full test, lint, and strict type-check suite with zero API keys and a throwaway SQLite database:

```bash
git clone https://github.com/MarkLernReBar/durable-agent-kernel.git
cd durable-agent-kernel
python3 -m pip install -e ".[dev]"

# End-to-end proof: crash-resume, zombie fencing rejection, lane circuit breaking,
# readback-verified release, and zero-byte secret leak check on raw SQLite storage
PYTHONPATH=src python3 examples/demo.py

# Full verification suite
PYTHONPATH=src python3 -m pytest -q
ruff check src tests examples
mypy src
```

Captured output from `PYTHONPATH=src python3 examples/demo.py`:

```text
--- Scenario 1: worker crash-resume and zombie fencing rejection ---
worker-a claimed entity-2 (fencing_token=1, lease=15s)
supervisor recovered expired work_keys: 1
worker-b committed entity-2 (fencing_token=2)
worker-b committed entity-1 (fencing_token=1)
zombie worker-a commit rejected: attempt already completed with different outcome
PASS: duplicate_results=0 stale_results=0

--- Scenario 2: CANARY -> SCALED -> PAUSED -> HALF_OPEN lane control ---
after 2 healthy canaries: mode=scaled circuit=closed concurrency=2
after fatal missing_tool: mode=paused circuit=open concurrency=0
after 35s cooldown supervisor reconcile: reopened=('enriching',) mode=canary circuit=half_open concurrency=1
PASS: lane progressed CANARY -> SCALED -> PAUSED -> HALF_OPEN

--- Scenario 3: strict phase reconciliation and readback-verified release ---
phase gate passed=True selected=2/2 blockers=()
publication state=completed writes=1 readback_match=True
PASS: idempotent release verified via destination readback

--- Scenario 4: opaque secret refs and recursive audit redaction ---
resolved secret repr: ResolvedSecret(value=**********, version='v3')
sanitized audit payload: {"Authorization": "[REDACTED]", "credential_ref": "tenant/acme/primary", "dsn": "postgresql://[REDACTED]@db.example.test/prod", "nested": ["upstream echoed [REDACTED]"], "secret_version": "v3"}
raw secret bytes present in SQLite file: False
PASS: zero raw secrets persisted in audit payload or SQLite database

DEMO OK
```

## Architecture

One immutable `RunRevision` anchors every phase contract, work item, fenced attempt, lane state transition, deterministic artifact projection, and readback-verified publication intent.

```mermaid
flowchart LR
    RC["RunContract + RunRevision<br/>immutable hashes and denominators"] --> WI["SqlExecutionRepository<br/>WorkItem + WorkAttempt + Budget"]
    WI --> SCH["ExecutionScheduler<br/>fencing lease + heartbeat"]
    SCH --> OP["BoundedOperatorExecutor<br/>timeout + schema + call caps"]
    OP --> LC["LaneController<br/>CANARY -> SCALED -> PAUSED"]
    LC --> SUP["ExecutionSupervisor<br/>lease recovery + HALF_OPEN"]
    SUP --> WI
    WI --> REC["PhaseReconciler<br/>strict ledger-only PhaseGateReport"]
    REC --> PROJ["ProjectionBuilder<br/>atomic os.replace + SHA-256 manifest"]
    PROJ --> REL["ManualReleaseGuard<br/>INTENT -> WRITING -> VERIFYING -> COMPLETED"]
    SEC["EnvironmentSecretResolver + Redactor"] --> PR["ProviderRuntime + AuditStore<br/>zero raw secrets persisted"]
```

## Module layout

Each component lives under `src/durable_agent_kernel/` with strict `mypy` typing (`py.typed`) and zero framework lock-in:

| Module | Responsibility |
| --- | --- |
| `execution/models.py` | Frozen Pydantic models for `RunRevision`, `WorkItem`, `WorkAttempt`, `WorkResult`, `PhaseContract`, `PhaseGateReport`, `LaneControllerState`, `DeliveryCandidateManifest`, and `PublicationIntent`. |
| `execution/sql.py` | `SqlExecutionRepository` supporting SQLite (`BEGIN IMMEDIATE`) and PostgreSQL with atomic work claiming, fencing-token verification, budget reservation and settlement, CAS lane updates, and publication leases. |
| `execution/scheduler.py` | `ExecutionScheduler` driving concurrent asyncio operator execution with background lease heartbeats, canary slot reservations, retry-exhaustion promotion, and CAS lane observation updates. |
| `execution/controller.py` | `LaneController` state transitions across `CANARY`, `SCALED`, and `PAUSED` with fatal-code circuit opening, backpressure step-down, and healthy-window concurrency ramping. |
| `execution/supervisor.py` | `ExecutionSupervisor` recovering expired leases, reconciling canary slot reservations, and reopening open circuits to `HALF_OPEN` after cooldown. |
| `execution/operators.py` | `ExecutionOperatorRegistry` and `BoundedOperatorExecutor` enforcing required tool capabilities, timeouts, model and tool call ceilings, per-attempt cost caps, and Pydantic input and output schemas. |
| `execution/reconcile.py` | `PhaseReconciler` evaluating `PhaseContract` invariants strictly from committed ledger state. |
| `execution/projection.py` | `ProjectionBuilder` staging deterministic, content-addressed candidate artifact directories atomically via `os.replace` and verifying SHA-256 hashes. |
| `execution/release.py` | `ManualReleaseGuard` executing idempotency-keyed destination writes with background lease heartbeats and mandatory destination readback checks. |
| `execution/kernel.py` and `execution/lifecycle.py` | `ExecutionKernel` and `DurableRunExecutor` composing planning, scheduling, supervision, reconciliation, and release-ready candidate staging. |
| `secrets.py`, `redaction.py`, `audit.py` | Opaque secret reference resolution (`ResolvedSecret`), thread-safe recursive secret redaction (`Redactor`), and append-only SQL `AuditStore` with idempotent command receipts. |
| `contracts.py`, `resilience.py`, `provider_runtime.py`, `providers/` | Frozen `RunContract` validation, `BudgetLedger`, `RetryExecutor`, `CircuitBreaker`, failure classification, and policy-bound `ProviderRuntime` with degraded fallback tracking. |

## Verification commands

Regenerate all test, type-check, and lint measurements from the repository root:

```bash
PYTHONPATH=src python3 -m pytest -q
ruff check src tests examples
mypy src
PYTHONPATH=src python3 examples/demo.py
```

<!-- PORTFOLIO_STACK_START -->
## Part of the Proof-Carrying Agents stack

Every repository under [`MarkLernReBar`](https://github.com/MarkLernReBar) replaces an agent guess with a mechanical proof.

| Layer | Repository | Mechanical guarantee |
| --- | --- | --- |
| Perception and decisions | [`decision-spec`](https://github.com/MarkLernReBar/decision-spec) | Selection over generation makes hallucinated citations unrepresentable |
| Perception and decisions | [`evidence-web`](https://github.com/MarkLernReBar/evidence-web) | Per-hop DNS pinning and structural CAPTCHA guards block SSRF and fake empty results |
| Perception and decisions | [`mail-oracle`](https://github.com/MarkLernReBar/mail-oracle) | RFC 1035 DNS topology and a 4-tier colleague lattice replace blind email guessing |
| Perception and decisions | [`measured-osint-skills`](https://github.com/MarkLernReBar/measured-osint-skills) | Holdout-measured OSINT playbooks backed by stdlib identity and write guards |
| Tools, streams, and effects | [`mcp-grant-proxy`](https://github.com/MarkLernReBar/mcp-grant-proxy) | Zero raw API keys inside the agent process via single-use HMAC-SHA256 grants |
| Tools, streams, and effects | [`agui-replay-ledger`](https://github.com/MarkLernReBar/agui-replay-ledger) | Crash-safe, tenant-isolated, hash-chained AG-UI stream replay in one SQLite file |
| Tools, streams, and effects | [`django-tenant-outbox`](https://github.com/MarkLernReBar/django-tenant-outbox) | Pre-effect authority checks and two-phase effect-once idempotency prevent double-charges |
| Tools, streams, and effects | [`durable-agent-kernel`](https://github.com/MarkLernReBar/durable-agent-kernel) (this repo) | Fencing-token leases, lane circuit breakers, phase reconciliation, and readback-verified release replace brittle cron loops |
| Operator workspaces | [`decisions-harness`](https://github.com/MarkLernReBar/decisions-harness) | ADR-backed operator workspace with live source-backed artifacts, step-by-step rewind, and decision-model-gated intake |
| Evals and governance | [`agent-behavior-eval`](https://github.com/MarkLernReBar/agent-behavior-eval) | Paired A/B workspaces, negative controls, and null-replay calibration expose fake eval wins |
| Evals and governance | [`arch-check`](https://github.com/MarkLernReBar/arch-check) | AST import boundaries and repo-verified YAML claims block architecture drift in CI |
| Fleet operations | [`survive-cap`](https://github.com/MarkLernReBar/survive-cap) | Kaplan-Meier survival curves and SHA-256 snapshot seals stop 2.4x queue overbooking |
| Fleet operations | [`bb-change-gate`](https://github.com/MarkLernReBar/bb-change-gate) | Zero-LLM `flock` SHA-256 gate skips unchanged cron ticks at $0 |
<!-- PORTFOLIO_STACK_END -->

## License

MIT. See [LICENSE](LICENSE).
