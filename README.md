# Multiagent Platform

A Scala foundation for building LLM-backed, stateful specialist teams that can
run as a Pekko cluster. A durable workflow coordinates the team on one problem,
collects its results, and presents the resulting proposal for human approval.
The platform keeps the agent domain deterministic and typed, puts model calls
behind an explicit boundary, and binds every specialist to a policy-scoped
external-world connection that future MCP adapters can implement.

This repository is intentionally a foundation rather than a collection of
predefined personas. Add a new agent by defining its typed protocol, behavior,
events, state, and an LLM/tool policy; deploy additional cluster members to
increase capacity.

## Documentation

- [Platform guide](docs/platform-guide.md) — architecture, lifecycle,
  persistence/recovery, scaling, MCP boundary, operational posture, trade-offs,
  and a prioritized extension roadmap.
- [Class and algorithm reference](docs/class-and-algorithm-reference.md) — the
  complete production type catalogue, persistent state contracts, and exact
  collaboration/delivery algorithms.

## Architecture

At runtime, a client starts a typed workflow for a named agent set. Pekko
Cluster Sharding routes the workflow to one member, where it snapshots the
selected team plan and dispatches problem-scoped specialists. Each specialist
persists its task and result before sending it through the typed protocol. The
workflow creates a draft only after the configured collaboration pattern
finishes, then waits for an explicit human decision.

```text
human / API
    |
    v
typed workflow command
    |
    v
Pekko Cluster Sharding ----> persistent workflow entity
    |                                |
    |                                +--> researcher agent (problem-scoped)
    |                                +--> critic agent (problem-scoped)
    |                                +--> synthesizer agent (problem-scoped)
    |                                             |
    v                                             v
human approval view <------ durable result outboxes / LLM adapter
    |
    +--> approve or reject proposal
```

The implementation is organized around the following design choices, mapped
directly to the project requirements:

| Requirement | Platform design |
| --- | --- |
| 1. Scala functional paradigm | Agent transitions are expressed as pure command/event/state decisions where possible. Effects such as model calls, persistence, and tools are isolated at the boundary; immutable values and algebraic data types describe the domain. |
| 2. Pekko Typed actors | Each agent is a `Behavior` with a sealed, typed command protocol. Supervision, timers, message adapters, and lifecycle management stay within Pekko Typed rather than classic actors. |
| 3. LLM per actor via `openai-scala-client` | An LLM gateway wraps the [Cequence openai-scala-client](https://github.com/cequence-io/openai-scala-client). An agent invokes the gateway for model work without exposing API credentials or provider-specific request details in its protocol. |
| 4. Horizontal scalability | Agent entities have stable ids and are distributed with Pekko Cluster Sharding. Start more compatible cluster members to rebalance entities and add throughput; callers address an entity id, never a specific node. |
| 5. Cluster persistence | Long-lived agent memory is represented by events and snapshots through Pekko Persistence. A production journal and snapshot store shared by cluster members preserves memory when an entity moves or a node restarts. |
| 6. Typed actor information exchange | Commands, replies, events, and external-work requests are explicit domain types. Agents communicate through `ActorRef[Protocol]` and `ask`/reply-to patterns, avoiding `Any` messages and stringly typed payloads. |
| 7. Future MCP access | A node-local registry resolves each specialist's named connection into a policy-bound tool capability. A future MCP adapter implements the raw connection; the core filters discovery and denies disallowed or unapproved calls before the adapter is reached. |
| Specialized cooperative teams | A sharded `WorkflowEntity` snapshots a named agent-set definition, deploys one isolated specialist entity per `(workflow, role)`, and drives parallel synthesis, a sequential pipeline, or a bounded proposal-review loop. |
| Human approval gate | A synthesized proposal is durably held in `AwaitingHumanApproval`; only typed `ApproveProposal` or `RejectProposal` commands transition it to a terminal decision. |

### Agent lifecycle and memory

An agent command should first be translated into a domain decision. Decisions
produce events, and events produce the next immutable state. Persisted events
are the durable source of agent memory; snapshots make recovery efficient.
Ephemeral items—such as an in-flight LLM request, a reply actor, or a timeout
handle—must not be treated as durable memory.

Terminal conversation history is bounded, while unresolved turns remain in
memory until their completion or failure is recorded. Agent-to-agent work and
peer results are kept in a durable outbound outbox and retried through the
typed protocol until the recipient has persisted them and sent a typed
acknowledgement. This gives business delivery at-least-once semantics without
persisting an `ActorRef`.

For production, use a journal and snapshot store reachable by every cluster
member (for example, database-backed Pekko Persistence plugins). Local or
in-memory persistence is appropriate only for development and tests, because
it cannot safely preserve or share agent memory across nodes.

### Scaling model

Each logical agent is addressed by an `AgentId`. Cluster Sharding ensures one
active entity per id and locates it independently of the caller's node. To
scale horizontally, run multiple application instances with the same actor
system, cluster name, serialization compatibility, and persistence backend.
Configure discovery/seed nodes so members form one cluster; then allow shard
rebalancing to spread entities across members.

LLM calls are external, variable-latency effects. Bound their concurrency and
use deadlines/retries appropriate to the model provider so adding nodes does
not accidentally overwhelm provider rate limits. Persist meaningful outcomes
or summaries, not credentials and not raw transient transport state.

The baseline uses the Cequence client's non-streaming `Future` API through the
application's Pekko transport. A crash after an external request is accepted
but before its result is recorded can cause a replayed pending turn, so model
invocation is deliberately at-least-once; a provider-specific adapter should
use a stable idempotency key wherever the provider supports one.

### Cooperative problem-solving workflows

Use `WorkflowClient` (or an HTTP/gRPC adapter built on it) to start a problem
with a stable `WorkflowId` and configured `AgentSetId`. The workflow creates
specialist ids scoped to that problem using independently URL-safe encoded
workflow and role components. Their LLM history and capability cannot leak
into another problem with the same role name—even when user/configuration ids
contain delimiters.

The supplied patterns are deliberately small and deterministic:

- `parallel-synthesis` dispatches all workers, persists their contributions,
  then dispatches a dedicated synthesizer.
- `sequential` dispatches one configured stage at a time and includes prior
  successful contributions in the next stage's task.
- `proposal-review-loop` dispatches a creator, two parallel critics, and a risk
  reviewer in bounded rounds. All configured review ratings must meet the
  threshold before the draft is eligible for human approval; otherwise the
  creator receives the durable justifications for another revision until the
  round cap is reached.

Every task and every agent-to-workflow result has a stable id and a durable
outbox. After recovery, pending tasks/results are resent and duplicates are
acknowledged safely. A failed specialist marks the workflow failed rather than
silently producing a draft.

The final result is accessible through `GetWorkflow` as a `WorkflowView`. An
approval UI, CLI, or HTTP/gRPC ingress renders the proposal whenever its status
is `AwaitingHumanApproval`, then calls `ApproveProposal` or `RejectProposal`
using the proposal id shown in that view. This is intentionally a separate
human-facing adapter: the workflow persists the approval gate and never
auto-approves a proposal. Approval of a solution does not authorize
side-effecting tool calls; those remain governed by the specialist's tool
policy and a separate tool-approval grant.

The repository includes a complete, local **bank-product legislation demo**:
[docs/bank-product-demo.md](docs/bank-product-demo.md). It provides a dated
EUR SME product scenario, two critics, a risk-policy/ontology reviewer, a
five-round configuration, and a loopback browser reviewer UI (with a console
alternative) that presents the proposal and review evidence for human approval.

### External-world and MCP extension path

MCP remains an adapter concern, not part of the persisted agent state machine.
At task execution, an `ExternalWorldBinding` is resolved against the local
registry into a `ScopedExternalWorld`. The scoped view exposes only tools
allowed by the role's `ToolPolicy`; it rejects unlisted servers/tools and
requires a matching `ToolApproval` for side-effecting definitions before the
raw deployment adapter is invoked. A missing tool-enabled adapter fails the
task durably instead of allowing the model to imply that it used a connection.

The bundled Cequence gateway intentionally uses the client's non-streaming
chat API and does not parse model text into tool calls. It receives the scoped
capability for a future tool-aware gateway, but does not execute it itself. An
MCP implementation should supply an `ExternalWorld` adapter for its named
connection, use typed tool calls/results, and persist a stable idempotency key
around any command execution.

Keep these safeguards at that boundary:

- allow-list servers and tools per agent or deployment;
- require explicit authorization for side-effecting tools;
- set execution timeouts, output limits, and cancellation behavior;
- redact secrets from events, logs, prompts, and persisted state; and
- turn external results into typed, validated values before they re-enter an
  agent protocol.

### Configuring specialist sets

`application.conf` contains a default `solution-team` with researcher, critic,
and synthesizer roles. Add a set by defining specialist prompts, models,
capabilities, a named external-world connection, a tool policy, and one of the
supported patterns:

```hocon
multiagent.agent-sets.release-plan {
  revision = "1"
  specialists = [
    {
      id = "analyst"
      system-prompt = "Identify constraints and evidence."
      model = ${multiagent.llm.model}
      external-world = "research"
      capabilities = ["analysis"]
    },
    {
      id = "planner"
      system-prompt = "Turn the analysis into a safe rollout plan."
      model = ${multiagent.llm.model}
      external-world = "disabled"
      capabilities = ["planning"]
    }
  ]
  collaboration { kind = "sequential", stages = ["analyst", "planner"] }
  human-approval { required = true }
}
```

Each specialist's prompt, model, external-world connection id, and tool policy
are copied into the persisted workflow plan at start. Connections are defined
under `multiagent.external-worlds`; keep endpoints and credentials deployment
local. The shipped `solution-team` is offline by default, so it can run safely
without a tool adapter. To enable an MCP connection, configure an `mcp-*` kind
with a non-empty endpoint, grant tools in that specialist's policy, and install
the matching `ExternalWorld` adapter on every cluster member eligible to host
agent shards. The registry will otherwise fail the task closed.

## Prerequisites

- A JDK compatible with the project's Scala/Pekko build (JDK 17 is a sensible
  default for a new deployment).
- [sbt](https://www.scala-sbt.org/) available on your `PATH`.
- An OpenAI-compatible credential for the configured model provider.
- For a multi-node or production run: reachable remoting ports and a shared
  Pekko Persistence journal/snapshot backend.

## Configuration

Configuration belongs in `application.conf` (or its deployment-specific
override). Keep secrets in environment variables or a secret manager, never in
version control. The application recognizes the following deployment-facing
variables:

| Variable | Purpose |
| --- | --- |
| `OPENAI_SCALA_CLIENT_API_KEY` | Primary API credential supplied to `openai-scala-client`. Required unless a secret-provider integration supplies the credential. |
| `OPENAI_API_KEY` | Convenience fallback when `OPENAI_SCALA_CLIENT_API_KEY` is absent. Set the primary name in deployments to make the intended client configuration explicit. |
| `PEKKO_REMOTE_HOST` | Canonical hostname/address advertised by Pekko Artery remoting. It must be reachable by other cluster members. |
| `PEKKO_REMOTE_PORT` | Canonical Pekko Artery remoting port. Assign a unique reachable port per local process. |
| `PEKKO_CLUSTER_SEED_NODES` | Comma-separated seed-node addresses used to join the cluster, typically in Pekko address form. Prefer discovery in orchestrated production deployments when available. |
| `PEKKO_CLUSTER_ROLES` | Comma-separated cluster roles. Use roles to constrain where sharded agent entities or supporting services may run. |
| `PEKKO_PERSISTENCE_JOURNAL_PLUGIN` | Override for the Pekko Persistence journal plugin id in production. Every member handling an entity must use a compatible, shared journal. |
| `PEKKO_PERSISTENCE_SNAPSHOT_PLUGIN` | Override for the Pekko Persistence snapshot-store plugin id in production. Keep it compatible with the selected journal and accessible from all relevant members. |

An example single-node shell setup:

```bash
export OPENAI_SCALA_CLIENT_API_KEY='replace-with-a-secret'
export PEKKO_REMOTE_HOST='127.0.0.1'
export PEKKO_REMOTE_PORT='25520'
export PEKKO_CLUSTER_SEED_NODES='pekko://multiagent@127.0.0.1:25520'
export PEKKO_CLUSTER_ROLES='agent'
```

The actor-system name in the seed-node address must match the application
configuration. Exact plugin ids and connection details are selected by the
deployment configuration; do not use a local-only journal for a clustered
production system.

## Run locally

From the repository root, compile and start one node:

```bash
sbt compile
sbt run
```

To exercise cluster behavior locally, start another process with a different
`PEKKO_REMOTE_PORT` and a seed-node list that includes the first node. Keep the
same actor-system name, cluster name, compatible application version, and
persistence configuration on both processes.

For a real cluster, use the included `application-postgres.conf` overlay and a
shared PostgreSQL database after applying the official Pekko Persistence JDBC
schema. For example, supply `POSTGRES_JDBC_URL`, `POSTGRES_USER`, and
`POSTGRES_PASSWORD`, then start with:

```bash
sbt -Dconfig.resource=application-postgres.conf run
```

The default `application.conf` is intentionally a local-development setup; it
does not make in-memory or local snapshots safe for multiple nodes.

## Test

Run the test suite with:

```bash
sbt test
```

Useful focused checks while developing include `sbt compile` and an integration
test profile that starts multiple nodes against a disposable shared persistence
backend. This document does not assert that any command has been run.

## Operational notes

- Treat entity ids, event schemas, serializers, and persistence ids as durable
  contracts. Evolve them compatibly and test recovery before deployment.
- Keep shard regions inside a trusted cluster network. An HTTP/gRPC/UI approval
  adapter must authenticate the reviewer and supply the verified identity to
  `WorkflowClient`; typed messages alone are not an authorization mechanism.
- Make model/provider failures observable and return typed failure replies;
  avoid blocking an actor while waiting for I/O.
- Monitor cluster membership, shard allocation, journal/snapshot latency, LLM
  request rate and failures, and tool invocations once MCP support is added.
- Rotate credentials through the deployment secret mechanism. Never write an
  API key into events, snapshots, logs, or the repository.
