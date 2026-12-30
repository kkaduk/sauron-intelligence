# Multiagent Platform Guide

## Purpose and scope

This repository is a Scala/Pekko Typed foundation for teams of LLM-backed
specialists that solve one problem cooperatively and place their result behind a
human approval gate. It is designed for workloads where a durable record of
work, explicit collaboration topology, role-scoped capabilities, and recovery
after node movement matter as much as the model response itself.

The platform is intentionally a foundation, not a finished product-management
or agent-operations suite. It supplies a durable core, three collaboration
patterns, and a safe external-world extension boundary. It does not yet ship an
authenticated HTTP/gRPC API, a live MCP adapter, an approval service for tools,
or production observability integrations.

Read this guide with the [class and algorithm reference](class-and-algorithm-reference.md).
For the configured legislation scenario and commands, use the
[bank-product demo runbook](bank-product-demo.md).

## What the platform does

A client starts a `WorkflowId` with a named `AgentSetId` and a problem. The
workflow snapshots the chosen configuration, creates one problem-scoped
specialist entity for each configured role, and directs their work using a
configured collaboration pattern. A result becomes a `SolutionProposal` only
after the pattern completes. The workflow then waits in
`AwaitingHumanApproval`; a matching `ApproveProposal` or `RejectProposal`
command is the only way to record the final decision.

```text
authenticated API / CLI / UI                  deployment-local services
          |                                              |
          v                                              v
   WorkflowClient -------------------> WorkflowEntity (event sourced)
          |                                |       ^
          |                                |       | durable result acknowledgement
          |                         typed task      |
          |                                v       |
          +--------------------------> AgentEntity --+
                                           |
                                           | non-blocking LLM gateway
                                           v
                                  openai-scala-client / provider

Future tool-aware gateway: AgentEntity -> ScopedExternalWorld -> MCP adapter
```

Every workflow and specialist is addressed by a stable logical ID, not a node
address. Pekko Cluster Sharding locates the active entity. Events and snapshots
allow a moved or restarted entity to reconstruct its state when the deployment
uses a journal and snapshot store reachable by all eligible nodes.

## Core concepts

| Concept | Meaning | Why it matters |
| --- | --- | --- |
| Agent set | A versioned configuration of specialists, prompts, models, capability bindings, collaboration pattern, and approval policy. | A workflow persists the resolved set at start, so later configuration changes do not rewrite an in-flight decision. |
| Specialist | A role such as researcher, critic, creator, or risk reviewer. | Its prompt, model, declared capabilities, and external-world policy are frozen into its workflow task. |
| Workflow | A durable coordinator for one problem. | It owns topology, task scheduling, result validation, and the human gate; it does not make a final business decision itself. |
| Agent | A durable, sharded worker entity addressed by `(workflow, specialist)`. | Its retained conversation and pending deliveries do not leak into another workflow using the same specialist name. |
| Task | A durable assignment sent from a workflow to one specialist. | Stable task, turn, and delivery IDs make redelivery safe after recovery. |
| Proposal | The latest draft held for human review. | It has a revision, model, timestamp, and stable proposal ID to prevent a stale approval. |
| External-world binding | A persisted connection ID plus tool policy, without credentials or live clients. | It lets a recovered agent resolve a local runtime adapter safely on its new node. |

## Architecture and trust boundaries

The core separates durable decisions from runtime effects.

```text
                   Durable, replicated by persistence
  ----------------------------------------------------------------
  workflow problem + agent-set snapshot + tasks + results + reviews
  agent turns + bounded projection + durable outbound delivery records
  ----------------------------------------------------------------
                                 |
                                 | resolves at execution time
                                 v
                       Node-local runtime dependencies
  ----------------------------------------------------------------
  LLM gateway, API credentials, shard placement, MCP adapters, endpoints,
  timers, ActorRefs, HTTP transports, and external-world clients
  ----------------------------------------------------------------
```

This distinction is purposeful:

- Actor references, credentials, and live MCP clients are never journaled.
- A persisted capability says *which named connection and policy* the role may
  use, not *how to authenticate* to it.
- An unavailable tool-enabled connection fails the task closed instead of
  allowing the agent to imply it accessed a source.
- Human proposal approval and approval of a side-effecting tool call are
  distinct concepts. The latter has only a contract today; it needs a real,
  authenticated approval service before production use.

## Functional and actor model

The code follows a functional-core/effectful-shell design.

- Immutable algebraic data types model commands, replies, events, state, task
  outcomes, and capability policies.
- `AgentMemory.evolve` and `WorkflowState.evolve` are pure reducers: an event
  deterministically produces the next in-memory projection.
- `AgentEntity` and `WorkflowEntity` convert commands into Pekko Persistence
  effects. They persist state-changing facts before sending business messages.
- Model and external-world access are asynchronous ports. Actors use
  `pipeToSelf`; they do not block a Pekko dispatcher thread while an LLM is
  running.

The practical result is that recovery replays the same domain state transition
logic rather than attempting to persist runtime machinery.

## Lifecycle of a workflow

1. An ingress calls `WorkflowClient.start` with a stable workflow ID, a
   configured set ID, and a non-empty problem.
2. `WorkflowEntity` persists `WorkflowStarted`, including a full resolved
   `AgentSetDefinition`, then persists initial `TaskScheduled` events.
3. The coordinator sends typed `ExecuteTask` messages through its
   `AgentDirectory`.
4. A specialist persists its `TurnAccepted` event before invoking the LLM.
5. On completion, the specialist persists either a model response or failure
   and queues a `WorkflowTaskResult` in its durable outbox.
6. The workflow validates task ownership and delivery identifiers, persists the
   result, extracts a review assessment when appropriate, and only then
   acknowledges the delivery back to the specialist.
7. The configured pattern schedules the next work or creates a proposal.
8. The workflow waits for a human command matching the current proposal ID.

The `GetWorkflow` read model includes the persisted source brief, task outcomes,
review evidence, current round, completion reason, proposal, status, and a
compact configuration snapshot (including the exact agent-set revision). The
local demo reviewer UI and any production UI should render this view rather
than reconstructing decision history from logs or rereading current HOCON.

## Collaboration patterns

Patterns are explicit state machines, not emergent agent-to-agent planning.
That makes their order, termination conditions, and audit trail predictable.

### Parallel synthesis

`ParallelSynthesis(workers, synthesizer)` starts all workers concurrently.
When each worker has a successful durable result, the workflow schedules the
dedicated synthesizer with those contributions embedded in its task prompt. The
synthesizer's successful answer becomes proposal revision 1.

```text
problem -> worker A --+
problem -> worker B --+--> all successful? --> synthesizer --> proposal --> human
problem -> worker N --+
```

Use it when independent perspectives are useful and a single role should
consolidate them. The synthesizer must be distinct from every worker.

### Sequential pipeline

`Sequential(stages)` starts the first stage. Each later stage is scheduled only
after all of its predecessors have succeeded. Its prompt contains prior
successful contributions. The final stage's answer becomes proposal revision 1.

```text
problem -> analyst -> designer -> reviewer -> final proposal -> human
```

Use it when later work depends directly on upstream evidence or transformation.
It is intentionally a linear pipeline; it is not a general DAG planner.

### Proposal review loop

`ProposalReviewLoop` models a controlled draft/review/revise cycle. It requires
exactly one creator, exactly two unique critics, one distinct risk reviewer, a
positive round cap, and a rating threshold from 1 to 3.

```text
round r creator draft
        |
        +--> critic 1 --+
        +--> critic 2 --+--> all reviews validated and >= threshold?
        +--> risk agent -+             | yes
                                      proposal r -> human approval
                                             |
                                            no
                                             v
                        r < max rounds? --> creator revision r+1
                                             |
                                            no
                                             v
                     latest draft + unresolved review evidence -> human approval
```

For each round, the creator runs once and the three reviewers run in parallel.
A completed five-round run can therefore issue up to 20 model invocations
before recovery retries are considered. The revision uses the creator's same
problem-scoped agent entity, but gets round-specific task, turn, result, and
proposal IDs.

Critics must return exactly one line of the form
`ACCEPTANCE_SCALE: 1`, `2`, or `3`; the risk reviewer must return
`RISK_RATING: 1`, `2`, or `3`; both must include a non-empty
`JUSTIFICATION` section. The workflow parses this envelope into typed durable
evidence. A malformed review fails the workflow rather than silently treating
the review as a pass.

All three ratings must meet the configured threshold. The bank demo uses a
threshold of 2, so every critic and the risk reviewer must return more than 1.
When the cap is reached with lower ratings, the workflow deliberately still
presents the latest draft *with its unresolved evidence* for a human decision.
This is escalation, not automated acceptance.

## Persistence, recovery, and delivery semantics

### Event-sourced memory

`AgentEntity` and `WorkflowEntity` use Pekko Persistence Typed event-sourced
behaviors and periodic snapshots. A snapshot reduces recovery time; the journal
remains the durable history. The current implementation does not configure
event deletion, so snapshot retention is not a data-retention policy.

Agent transcript projection is bounded: it keeps the newest configured number
of terminal turns and retains all unresolved turns. This prevents a completed
conversation from growing indefinitely in the active state while ensuring a
pending model callback remains addressable. Peer answers are similarly bounded.
The journal still contains historical events, and the inbound/delegated/
acknowledged message-ID sets are currently unbounded. Deployments with long
lifetimes need a retention, compaction, and privacy design beyond the baseline.

### Durable outbox and retries

The platform uses a persist-before-send pattern:

```text
sender persists pending delivery
       -> sends typed message
       -> receiver persists receipt/result
       -> receiver sends typed acknowledgement
       -> sender persists acknowledgement and removes outbox entry
```

Timers and recovery redrive pending outbound deliveries. A workflow also
resends tasks for which no durable result has arrived. Stable identifiers and
receiver-side deduplication make duplicate business messages safe.

This is **at-least-once delivery**, not exactly-once delivery. In particular, a
crash after a model provider accepts a request but before the answer is
persisted can cause the pending turn to be invoked again after recovery. A
production gateway should use provider-supported idempotency keys where
available, and side-effecting tools need their own durable idempotency and
approval protocol.

### Cluster requirements

To scale agents horizontally, run compatible nodes in the same Pekko cluster:

- use the same actor-system name, compatible serializers/event schemas, and
  agent-set configuration;
- make Artery addresses and seed/discovery configuration reachable;
- give every node that may host an agent entity the required LLM access and
  external-world adapters;
- use a shared, production journal and snapshot backend for entities that can
  move between nodes; and
- constrain placement with cluster roles when appropriate.

The default configuration uses in-memory journal and local snapshots for local
development. It is not suitable for durable, multi-node operation. The
`application-postgres.conf` overlay shows how the runtime selects Pekko
Persistence JDBC plugins, but database schema, operations, backups, and
secrets remain deployment responsibilities.

## LLM integration

Every agent turn passes through the `LlmGateway` port. The bundled
`CequenceOpenAiGateway` converts platform prompt roles to
`openai-scala-client` messages and uses the client's non-streaming chat
completion API. It is shared per process and closed during coordinated
shutdown.

The gateway gives the platform a provider boundary, but it is intentionally
minimal:

- no streaming token interface;
- no token, cost, deadline, quota, circuit-breaker, or concurrency policy;
- no provider idempotency integration; and
- no tool-call translation.

Model exception handling returns a retryable `LlmFailure`. A model credential
is resolved from `OPENAI_SCALA_CLIENT_API_KEY`, with `OPENAI_API_KEY` as a
fallback. Credentials are not persisted by the platform.

## External world and MCP extension path

The platform is ready to host MCP at the boundary but does not include a live
MCP transport implementation yet.

```text
persisted SpecialistCapability
  -> ExternalWorldBinding(connection ID + ToolPolicy)
  -> node-local ExternalWorldRegistry
  -> ScopedExternalWorld (policy enforcement)
  -> raw ExternalWorld adapter
  -> future MCP server/client transport
```

`ScopedExternalWorld` filters discovered tools by allowed server and allowed
tool name. Before execution it rejects disallowed calls, verifies that the tool
is actually exposed, and requires a matching `ToolApproval` for a
side-effecting tool when policy says so. Missing tool-enabled adapters fail
closed. A disabled connection or a policy with no allowed tools resolves to a
safe no-tools adapter.

Two important boundaries remain unfinished:

1. `PlatformBootstrap` configures the registry without installing actual MCP
   adapters. Merely setting an `mcp-*` endpoint in HOCON does not enable MCP.
2. `CequenceOpenAiGateway` receives a scoped world in `LlmRequest` but does not
   inspect model output or call tools. A future tool-aware gateway must turn
   provider-native tool calls into typed `ToolCall` values, route them through
   the scoped policy, feed validated results back to the model, and record
   auditable tool lifecycle facts.

Do not grant broad shell access, customer-data access, unrestricted web access,
or payment execution to an agent merely because an MCP endpoint exists. Start
with read-only, role-specific tools, strict allow-lists, output limits,
timeouts, redaction, access logging, and an authenticated tool-approval flow.

## Configuration guide

`PlatformSettings` reads HOCON under `multiagent` and validates agent sets
before shard regions start. A specialist definition contains:

- `id`, `system-prompt`, and `model`;
- a named `external-world` connection;
- declared `capabilities`; and
- an optional `tool-policy` with allowed servers, allowed tools, and whether
  side effects require approval.

An agent set also has a `revision`, a `collaboration` block, and
`human-approval.required`. The current invariant requires human approval for a
solution-producing set. A workflow records the full resolved definition in its
first event, so revise a set by changing its revision/configuration and start a
new workflow rather than expecting old workflows to mutate.

The settings loader accepts `disabled` and `mcp-*` external-world kinds. An MCP
kind must have a non-empty endpoint, but an endpoint alone is only deployment
metadata; a compatible adapter is still required on eligible agent nodes.

`EnvironmentOverrides` supports a bounded deployment overlay for remote host,
remote port, seed nodes, cluster roles, persistence plugin IDs, and LLM model.
It safely quotes string values and accepts only valid port numbers. Use a secret
manager or environment injection for credentials rather than HOCON source
control.

## Governance, security, and operational posture

The platform provides useful controls but is not a complete security boundary.

| Baseline control | What it does | Production work still needed |
| --- | --- | --- |
| Human proposal gate | Prevents workflow code from automatically approving or launching a proposal. | Authenticate the human at ingress, authorize their role, retain approval evidence, and support separation of duties. |
| Stale proposal protection | Requires an approval/rejection command to reference the current proposal ID. | Add optimistic UI/API versioning and meaningful approval workflow policy. |
| Typed protocols | Makes permitted messages explicit at compile time. | Secure the cluster network and authenticate external ingress; a typed message is not identity proof. |
| Scoped tool policy | Enforces server/tool allow-lists and can require a matching tool approval value. | Persist/validate approvals, use exact server/tool permissions if needed, and audit every invocation. |
| Credential-free events | Does not journal API keys, endpoints, ActorRefs, or live clients. | Encrypt data at rest/in transit, redact logs, classify data, and set retention/deletion policies. |
| Fail-closed unavailable tools | Fails specialized work if its named tool-enabled runtime connection is absent. | Monitor configuration drift and validate every eligible node before accepting work. |

Raw task prompts, model answers, review justifications, and proposal text are
persisted. They may contain sensitive, confidential, copyrighted, or personal
data supplied by users or tools. Before handling real customer or regulated
data, add tenant isolation, authorization, data classification, redaction,
encryption, retention/deletion controls, incident response, and legal review.

## Strengths and trade-offs

| Strengths | Trade-offs / limits |
| --- | --- |
| Event-sourced workflow and agent state make review history, recovery, and audit reconstruction straightforward. | Events can grow indefinitely; snapshot cadence is not a retention policy, and raw content may be sensitive. |
| Typed actor protocols remove untyped mailbox payloads and isolate placement behind directories/clients. | Typed messages do not supply authentication, authorization, tenant isolation, or an external API. |
| Sharding supports horizontal placement and failover of logical entities. | Multi-node correctness depends on shared persistence, compatible config/schema, and operationally healthy cluster infrastructure. |
| Immutable, versioned agent-set snapshots make an in-flight run reproducible. | Prompt/model behavior can still vary with provider changes; runtime adapters/endpoints are intentionally not frozen. |
| Durable outboxes and ID-based deduplication protect business delivery through retries/recovery. | Semantics are at-least-once; LLM calls and eventual tools can repeat after a crash. |
| Explicit collaboration patterns are testable and auditable. | They are deliberately limited: sequential is linear, review loop requires exactly two critics, and there is no generic planner/DAG engine. |
| Review parsing turns scores and justifications into structured evidence. | It uses a strict text envelope; malformed model output fails the whole workflow and proposals themselves have no formal schema. |
| Future MCP boundary is policy-first and fails closed. | No live MCP adapter, tool-aware model loop, durable tool approval, or tool observability is included today. |
| A human gate remains active even after a review-round cap. | A capped proposal with score-1 findings can still reach a human; governance must make unresolved evidence unambiguous. |

## Recommended future extensions

The following sequence keeps the current architecture intact while closing the
highest production gaps.

### 1. Production ingress and governance

- Add HTTP/gRPC endpoints backed by `WorkflowClient` and `AgentClient`.
- Authenticate callers and derive approver/reviewer identity from verified
  credentials instead of accepting a caller-supplied string.
- Add role-based authorization, tenant boundaries, approval delegation,
  separation-of-duties rules, immutable approval evidence, and notifications.
- Harden the loopback demo reviewer UI into an authenticated reviewer surface
  with authorization, workflow ownership, audit evidence, and separation of
  duties.

### 2. Tool-aware MCP integration

- Implement an `ExternalWorld` MCP adapter for the selected MCP transport.
- Add a tool-aware LLM gateway that handles provider-native tool calls without
  parsing free-form text as commands.
- Persist a durable tool-call lifecycle with idempotency keys, timeout,
  cancellation, output-size limits, and sanitized results.
- Replace the current `ToolApproval` value-only contract with an authenticated,
  persisted approval service and an audit trail.

### 3. Reliability and scale controls

- Add provider-specific idempotency, bounded LLM concurrency, rate limiting,
  timeouts, retries with backoff/jitter, circuit breakers, and cost/token
  budgets.
- Add dead-letter/reconciliation processes for permanently failing tasks and
  operator-directed retry or cancellation.
- Design event/data retention, deletion, and deduplication-window policies;
  bound or compact ID sets safely.
- Add cluster and persistence readiness checks so nodes without required model
  or tool capabilities cannot receive incompatible entity shards.

### 4. Observability and evaluation

- Emit structured logs, metrics, traces, and audit events for workflow state,
  shard movement, persistence latency, model use, tool calls, review scores,
  and approval lead time.
- Build replay/evaluation tooling from durable events, with sanitized test
  fixtures and prompt/model version tracking.
- Add quality and safety evaluations for proposal schema compliance, review
  calibration, hallucination resistance, and approval outcomes.

### 5. Richer problem solving

- Generalize collaboration to DAGs, conditional branches, quorum/reviewer
  counts, deliberation protocols, escalation, and human-in-the-loop pauses.
- Define structured proposal, citation, evidence, and risk-register schemas;
  validate them before human review.
- Add managed knowledge/RAG connectors with source provenance, freshness,
  access control, and data-governance policies.
- Support workflow cancellation, compensation, deadlines, and controlled
  re-open/revision after a human rejection.

## Verification and safe rollout

The repository test suite covers pure memory evolution, policy enforcement,
typed agent execution, workflow patterns, review-loop revision/cap behavior,
and HOCON validation. It does not prove multi-node persistence, live provider
behavior, live MCP execution, security controls, or database recovery.

For a production rollout:

1. Start with a non-sensitive, offline fixture and a single durable workflow.
2. Test recovery and duplicate delivery against the actual shared journal.
3. Add an authenticated read-only review UI before granting tool access.
4. Introduce one read-only MCP tool behind a narrow role policy and observe it.
5. Add durable tool approval and idempotency before any side effect.
6. Load test model quotas, shard movement, persistence latency, and review
   quality before expanding role count or customer scope.

The bank-product demo follows the first of these stages: it uses dated offline
fixtures, no live external tools, a five-round review cap, and loopback browser
and console reviewers that are explicitly not authentication boundaries.
