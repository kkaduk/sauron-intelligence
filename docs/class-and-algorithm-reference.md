# Class and Algorithm Reference

## Scope and reading guide

This is the implementation reference for the Scala source under
`src/main/scala`. It catalogues every production trait, object, case class,
sealed algebraic data type, significant nested private helper, and test class.
Scala companions are described with the type they construct unless their
algorithm is independently important. The aim is to answer three maintenance
questions:

1. Which values are durable contracts versus node-local runtime objects?
2. Which component owns a decision or side effect?
3. Which algorithm turns inputs into a proposal, delivery, or state transition?

`CborSerializable` marks values that may cross an actor boundary or enter a
Pekko event journal. It does not itself make a type safe to expose outside the
cluster or to retain indefinitely.

```text
domain     = durable vocabulary: IDs, commands, events, state, views
ports      = provider/tool effect boundaries
runtime    = persistent behaviors, sharding, typed client facades
app        = settings, composition root, normal main, local demo ingress
tests      = behavior evidence, not production components
```

The [platform guide](platform-guide.md) describes operational implications,
trade-offs, and future work. This reference focuses on code responsibility and
algorithms.

## Complete type map

### `domain/AgentModel.scala`

| Type | Durable? | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- | --- |
| `CborSerializable` | Marker | Marks values intended for Pekko messages/events. | Bound to Jackson CBOR in configuration. Apply it to domain values; do not use it for secrets or live runtime handles. |
| `AgentId` | Yes | Stable logical address of an agent entity. | Requires a non-empty value; Cluster Sharding routes by this value. |
| `TurnId`, `MessageId`, `CorrelationId` and their companions | Yes | Identify a model turn, business message, and request/reply relationship. | Each companion offers `random()` using UUID. Stable caller/workflow IDs provide idempotency; correlation IDs relate peer work to peer answers. |
| `PromptRole` (`System`, `User`, `Assistant`) | Yes within a turn | Provider-neutral speaker role. | Mapped by the LLM gateway to the Cequence client message type. |
| `PromptMessage` | Yes within a turn | One canonical prompt message. | `AgentMemory.conversation` constructs the ordered system/history vector. |
| `TurnOrigin` (`User`, `Peer`, `Workflow`) | Yes | Records why a turn exists and, for peer/workflow turns, where a completion belongs. | Completion routing dispatches a peer answer only for `Peer`, a durable task result only for `Workflow`, and neither for `User`. |
| `TurnStatus` (`Pending`, `Completed`, `Failed`) | Yes | Captures lifecycle and result of a model invocation. | Pending status makes recovery redrive the model; terminal status feeds transcript retention. |
| `TurnRecord` | Yes | Durable record of a single prompt/model turn, including optional frozen specialist capability. | Becomes a `TurnAccepted` event, then receives a terminal status through a response/failure event. |
| `AgentMessage` | Yes | Typed unit of delegated work between agents. | Carries a stable message ID and correlation ID; receiver deduplicates receipt. |
| `PeerAnswer` | Yes | Typed response from a worker agent to the original peer. | Carries the original message ID so sender can connect it to the request. |
| `OutboundDelivery` (`Work`, `Answer`) | Yes | Payload variants for agent-to-agent outbox work. | `messageId` is delegated to the wrapped payload. |
| `PendingDelivery` (`ToAgent`, `ToWorkflow`) | Yes | Durable route plus payload awaiting acknowledgement. | Stores logical IDs instead of `ActorRef`; safe to replay after relocation. |
| `AgentEvent` and all variants | Yes | Complete event-journal vocabulary for agent memory and delivery. | `TurnAccepted`, `ModelResponseRecorded`, and `ModelInvocationFailed` evolve turns; `WorkReceived`, `WorkDelegated`, `DeliveryAcknowledgedRecorded`, `PeerAnswerRecorded`, `PeerAnswerQueued`, `WorkflowResultQueued`, and `WorkflowResultDeliveryAcknowledged` implement receipt/outbox state. |
| `AgentMemory` | Yes, projection | Immutable agent state: turns, order, receipt/dedup IDs, pending outbox, peer answers, and retention limit. Constructor is private to preserve invariants. | Read helpers expose turns, pending work, deliveries, and a canonical conversation. It is rebuilt by folding `AgentEvent`s. |
| `AgentMemory.empty` | Initial projection | Builds an empty state with a positive terminal-turn limit. | Rejects a non-positive limit. |
| `AgentMemory.evolve` | Pure reducer | The functional core for agent state. | Applies exactly one event deterministically; unknown/mismatched events leave incompatible pieces unchanged. |

`AgentMemory.addTurn`, a private helper, is the transcript-compaction
algorithm: it retains the last `turnLimit` terminal turns **plus every pending
turn**. The three message-ID sets are not compacted, so long-lived entities need
an additional retention design.

### `domain/AgentProtocol.scala`

| Type | Durable / runtime | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- | --- |
| `AgentCommand` | Typed actor protocol | The complete mailbox contract for an `AgentEntity`. | Sealed so callers and entities agree on every accepted message category. |
| `AgentCommand.SubmitTurn` | Runtime command | Accepts a user-originated turn with a supplied stable ID and reply address. | Idempotently replies `Accepted` or `AlreadyKnown`. |
| `GetTurn`, `GetMemory` | Runtime query | Read an individual turn or bounded memory view. | Reply only; do not persist an event. |
| `Delegate` | Runtime command | Requests agent-to-agent work. | Persists an outbox record before sending it. |
| `ExecuteTask` | Runtime command carrying durable task | Receives a workflow assignment. | Rejects duplicates by agent/turn ID; creates a capability-aware workflow-originated turn. |
| `WorkflowResultAcknowledged` | Runtime acknowledgement | Lets the workflow clear an agent's task-result outbox record. | Verifies destination workflow, task, and delivery ID before persisting acknowledgement. |
| `ReceiveWork`, `DeliveryAcknowledged`, `ReceivePeerAnswer` | Runtime peer protocol | Deliver typed work/answer or acknowledge a business message. | Receiver persists receipt/answer before it acknowledges; duplicate work is re-acknowledged safely. |
| `ModelCompleted` | Internal runtime command | `pipeToSelf` wrapper for an asynchronous LLM completion/failure. | Only affects a still-pending turn; late/repeated callbacks are ignored. |
| `RetryPendingDeliveries`, `Stop` | Internal runtime command | Timer redrive and sharding passivation signal. | Timer resends outbox records; stop ends behavior. |
| `TurnSubmission` (`Accepted`, `AlreadyKnown`) | Typed reply | Reports idempotent user-turn submission. | `AlreadyKnown` exposes current persisted status. |
| `DelegationSubmission` (`Accepted`, `AlreadyKnown`) | Typed reply | Reports idempotent peer-work submission. | Stable message IDs prevent duplicate delegated records. |
| `TurnView`, `MemoryView` | Read model | Safe query result shapes for a caller. | `MemoryView` exposes ordered retained turns and retained peer answers, not internal sets/outbox state. |
| `LlmFailure`, `LlmCompletion` | Typed effect result | Provider-neutral success/failure values. | `retryable` describes provider/adapter classification; it is not a workflow-level retry policy. |

### `domain/WorkflowModel.scala`

| Type | Durable? | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- | --- |
| `WorkflowId`, `AgentSetId`, `SpecialistId`, `WorkflowTaskId`, `ProposalId`, `ExternalWorldConnectionId` | Yes | Non-empty value types for a problem, configuration, role, task, proposal, and named tool connection. | `WorkflowId.random()` and `ProposalId.random()` use UUIDs. Workflow code normally derives proposal IDs deterministically for revisions. |
| `WorkflowScopedIds` | Pure helper object | Derives specialist agent, task, turn, delivery, and proposal IDs for one workflow. | URL-safe Base64 encodes each component before joining with `.`. This is injective across delimiter-containing IDs; round/revision must be positive. Same `(workflow, specialist)` means same agent ID across revisions. |
| `ExternalWorldBinding` | Yes | Credential-free link from a role to a connection ID and `ToolPolicy`. | Resolved against a node-local registry only at execution/recovery time. |
| `SpecialistCapability` | Yes | Frozen role definition attached to a task: prompt, model, binding, capabilities. | Rejects empty prompt/model. Its snapshot makes existing workflows independent of later HOCON edits. |
| `CollaborationPattern` | Yes | Strategy algebra for how a workflow schedules specialists. | `participants` supports validation that every referenced specialist exists. |
| `ParallelSynthesis` | Yes | Defines parallel workers and a dedicated synthesizer. | Requires non-empty, unique workers and a distinct synthesizer. |
| `Sequential` | Yes | Defines an ordered stage list. | Requires a non-empty unique linear stage list. |
| `ProposalReviewLoop` | Yes | Defines creator, two critics, risk reviewer, cap, and rating threshold. | Enforces exactly two unique critics; creator/risk/critics must all be distinct; positive cap required. |
| `ReviewRating` (`NotAccepted`, `Moderate`, `Accepted`) | Yes | Three-level typed score. | Values map to 1, 2, 3; `fromInt` rejects everything else. |
| `ReviewAssessment` | Yes | Validated reviewer evidence: rating plus non-empty justification. | Created only after workflow parser validates a successful review response. |
| `WorkflowTaskPurpose` | Yes | Labels task intent: `Contribution`, `InitialProposal`, `RevisedProposal`, `Critique`, or `RiskAssessment`. | Controls prompt instructions and whether output is parsed as an assessment. |
| `ReviewLoopCompletion` | Yes | Records why the loop stopped: `RatingsAccepted` or `MaxRoundsReached`. | Makes unresolved score evidence visible rather than hiding a capped loop. |
| `HumanApprovalPolicy` | Yes | Records human-gate requirement in the set definition. | Current invariant rejects `required = false`; all solution teams require human approval. |
| `AgentSetDefinition` | Yes | Versioned, resolved configuration snapshot of specialists, pattern, and approval policy. | Validates non-empty specialists and that the collaboration pattern references known participants. |
| `WorkflowTask` | Yes | Durable assignment to one problem-scoped specialist. | Carries deterministic IDs, frozen capability/prompt, positive round, and purpose. |
| `WorkflowTaskOutcome` (`Succeeded`, `Failed`) | Yes | Terminal task result classification. | Failed outcomes include retryability but current coordinator fails the workflow rather than auto-retrying the task. |
| `WorkflowTaskResult` | Yes | Result carried from agent durable outbox to workflow. | Includes workflow/task/delivery/agent/specialist identities so coordinator can validate ownership before recording. |
| `SolutionProposal` | Yes | Immutable current draft held for human decision. | Contains proposal ID, text, model, timestamp, and positive revision. |
| `WorkflowStatus` (`New`, `Collaborating`, `AwaitingHumanApproval`, `Approved`, `Rejected`, `Failed`) | Yes | State-machine status for the problem. | Only awaiting status accepts a human approval/rejection; terminal states no longer accept contributions. |
| `WorkflowEvent` and all variants | Yes | Complete journal vocabulary for coordinator state. | `WorkflowStarted`, `TaskScheduled`, `TaskResultRecorded`, `ReviewRoundStarted`, `ReviewAssessmentRecorded`, `ReviewLoopCompleted`, `WorkflowFailed`, `ProposalCreated`, `ProposalApproved`, and `ProposalRejected` are folded by `WorkflowState.evolve`. |
| `WorkflowState` | Yes, projection | Immutable workflow memory holding persisted plan/problem/tasks/results/assessments/round/proposal/status. | Lookup helpers select role+round output; `pendingTasks` drives redelivery and recovery. |
| `WorkflowState.empty`, `WorkflowState.evolve` | Initial state and pure reducer | Initialize and fold coordinator state. | `evolve` is deterministic, with no actor or model side effect. |

### `domain/WorkflowProtocol.scala`

| Type | Durable / runtime | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- | --- |
| `WorkflowCommand` | Typed actor protocol | Complete mailbox contract for `WorkflowEntity`. | Defines client ingress, specialist result receipt, human gate, timer retry, and passivation. |
| `StartProblem` | Runtime command | Starts a new workflow with an agent-set ID and problem. | Validates non-empty problem/configured set and is idempotent once state exists. |
| `GetWorkflow` | Runtime query | Reads a human-facing workflow view. | Does not alter persistence state. |
| `ReceiveTaskResult` | Runtime command carrying durable result | Receives only an agent outbox result. | Validates IDs before persist; duplicate result is acknowledged again. |
| `ApproveProposal`, `RejectProposal` | Runtime human command | Record the human's decision and comment/feedback. | Require current proposal ID and `AwaitingHumanApproval`; otherwise reply typed stale/not-awaiting result. |
| `RetryPendingTasks`, `Stop` | Internal runtime command | Redrives outstanding task assignments or passivates. | Pending tasks are resent only while collaborating. |
| `WorkflowStartReply` | Typed reply | Reports `Accepted`, `AlreadyKnown`, `UnknownAgentSet`, or `InvalidProblem`. | Keeps ingress validation separate from actor exceptions. |
| `HumanApprovalReply` | Typed reply | Reports `Approved`, `Rejected`, `NotAwaitingApproval`, or `StaleProposal`. | Proposal-ID matching prevents decision against an earlier revision. |
| `WorkflowTaskView` | Read model | Exposes each task's role, outcome, round, purpose, and parsed assessment. | Does not expose internal actor routes or capabilities. |
| `WorkflowConfigurationView` | Read model | Compact persisted agent-set metadata for a reviewer. | Includes exact agent-set revision, collaboration kind, and review-loop cap/threshold when applicable; it is projected from the workflow snapshot, not live HOCON. |
| `WorkflowView` | Read model | Human/API report of workflow status and evidence. | Includes persisted source brief, compact configuration snapshot, current proposal, sorted tasks, current round, and review-loop terminal reason. |

### `ports/LlmGateway.scala`

| Type | Runtime only? | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- | --- |
| `LlmRequest` | Yes | Provider-neutral invocation input: agent/turn/model/messages and optional scoped world. | The world is node-local and deliberately not actor-message/persisted data. |
| `LlmGateway` | Yes | Asynchronous model effect boundary. | `complete` returns `Future[Either[LlmFailure, LlmCompletion]]`; actors transform it into `ModelCompleted` through `pipeToSelf`. |
| `LlmGateway.unavailable` | Yes | Safe no-credential/no-provider implementation. | Immediately returns a non-retryable failure; startup can succeed without a key but the first turn fails visibly. |

### `ports/ExternalWorld.scala`

| Type | Durable / runtime | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- | --- |
| `ToolDefinition` | Cross-boundary value | Describes server, tool, JSON input schema, and side-effect flag. | Used to filter discovery and decide whether approval is required. |
| `ToolPolicy` | Durable in capability | Per-specialist allow-list and side-effect rule. | Current policy uses independent server and tool sets, effectively allowing their permitted cross-product. |
| `ToolCall` | Cross-boundary value | Request to invoke one named tool with JSON arguments and idempotency key. | Requires non-empty key/server/tool; a future adapter must honor idempotency. |
| `ToolApproval` | Cross-boundary value | Contract for a separately approved side-effecting call. | Current implementation only checks matching idempotency key; it is not yet a persisted/authenticated/expiring grant. |
| `ToolResult`, `ToolFailure` | Cross-boundary value | Typed result or classified failure from a tool adapter. | `retryable` can inform future policy but does not trigger a built-in tool retry loop. |
| `ExternalWorldConnection` | Runtime configuration | Named deployment connection kind, endpoint, description. | Endpoint/credentials are not stored in workflows or agents. |
| `ExternalWorld` | Runtime port | Raw adapter interface with tool discovery and execution. | An MCP client belongs behind this trait. It never receives role policy directly. |
| `ScopedExternalWorld` | Runtime port | Safe per-role view of exactly one connection. | Offers filtered discovery and guarded execution after policy checks. |
| `ExternalWorldRegistry` | Runtime port | Resolves a durable binding to an installed node-local scoped capability. | `bind` fails closed if connection is absent or a tool-enabled adapter is missing. |
| `ExternalWorldRegistry.empty` | Runtime safe default | Registry with no usable connections. | Every bind returns a non-retryable missing-connection failure. |
| `ExternalWorldRegistry.configured` | Runtime factory | Builds a registry from deployment configuration, installed adapters, and execution context. | Disabled/no-tool bindings get a no-tools adapter; tool-enabled bindings need a matching raw adapter. |
| `PolicyBoundExternalWorld` (private) | Runtime implementation | Enforces one binding's policy before reaching the raw adapter. | Discovery filters allowed server/tool names; execution rejects forbidden calls, re-discovers definition, requires matching approval for side effects, and converts unexpected adapter failures to retryable `ToolFailure`. |
| `ExternalWorld.disabled` | Runtime safe adapter | No-tools fallback. | Discovers nothing and rejects every execution terminally. |

### `runtime/AgentSharding.scala` and `runtime/AgentEntity.scala`

| Type | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- |
| `AgentSettings` | Validated node/runtime settings for an agent entity: default model/prompt, memory bound, snapshot cadence, retry interval, optional placement role. | Does not enter durable state; rejects invalid/empty values. |
| `AgentDirectory` | Typed logical `tell` route by `AgentId`. | Hides the current shard/node from callers and other agents. |
| `AgentSharding` | Starts the `AgentEntity` shard region and returns an `AgentDirectory`. | Registers `AgentEntity.TypeKey`, passes local dependencies into entity construction, applies optional role restriction, and uses `Stop` for passivation. |
| `AgentEntity` | Event-sourced, sharded specialist behavior. | Constructs role-aware prompts; resolves local external world; persists turns/results/outbox records before business sends; uses timers/recovery to redrive. `TypeKey` is the cluster-sharding entity key. |

`AgentEntity` has these private algorithm helpers:

| Helper | Responsibility |
| --- | --- |
| `systemPromptFor` | Merges the default or frozen specialist prompt with declared capabilities and truthful external-world instructions. |
| `requestFor` | Creates one provider-neutral `LlmRequest` from current retained conversation, chosen model, and resolved scoped world. |
| `resolveExternalWorld` | Binds a task's persisted capability on the current node and converts a tool failure to `LlmFailure`; missing capability means no world. |
| `invokeModel` | Calls the asynchronous gateway and maps successful, failed, or thrown futures to internal `ModelCompleted`. |
| `redrivePending` | Reinvokes every persisted pending turn after recovery. |
| `sendDelivery`, `redrivePendingDeliveries` | Route one or all durable outbox records through typed agent/workflow directories. |
| `peerAnswerFor`, `workflowResultFor` | Derive the correct terminal business payload from turn origin and completion/failure. |
| `peerTurnId` | Creates a stable peer-turn ID from the inbound message ID. |

`AgentEntity` command algorithm in detail:

1. `SubmitTurn` persists `TurnAccepted` before requesting the model.
2. `ExecuteTask` checks that the assignment belongs to this agent and has not
   already created its stable turn. It freezes specialist capability in the
   turn. An unavailable dedicated connection becomes a persisted failed task
   result without calling the LLM.
3. `ReceiveWork` persists both the receipt and a peer-originated pending turn,
   then sends acknowledgement and invokes the model. A duplicate is simply
   re-acknowledged.
4. `ModelCompleted` persists terminal model state. Workflow/peer completions
   also persist a pending result/answer delivery before sending it.
5. `DeliveryAcknowledged` or `WorkflowResultAcknowledged` clears the matching
   durable outbox entry only after identity checks.
6. The fixed retry timer resends outstanding deliveries. `RecoveryCompleted`
   reinvokes persisted pending turns and resends every pending delivery.

The recovery algorithm makes external model invocation **at least once**. A
completion that arrives after another completion/recovery is safe because only
a still-pending persisted turn is accepted.

### `runtime/WorkflowSharding.scala`, `runtime/WorkflowDirectory.scala`, and `runtime/WorkflowEntity.scala`

| Type | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- |
| `WorkflowSettings` | Validated runtime set map, snapshot cadence, task retry interval, and optional role. | Requires at least one set; set definitions are used only when starting a new workflow. |
| `WorkflowDirectory` | Typed logical route by `WorkflowId`. | Lets agents send results without retaining an `ActorRef`. |
| `WorkflowDirectory.unavailable` | Safe default route. | Drops sends for agents intentionally used outside a workflow; useful for isolated tests/defaults. |
| `WorkflowSharding.directory` | Route factory. | Obtains a stable `ClusterSharding` entity reference by workflow ID. |
| `WorkflowSharding.start` | Starts coordinator shard region. | Registers `WorkflowEntity` with optional placement role and `Stop` passivation message. |
| `WorkflowEntity` | Event-sourced, sharded coordinator and proposal gate. | Derives workflow-scoped IDs, persists tasks/results/reviews/proposals, sends typed assignments, validates evidence, redrives pending tasks, and owns human transitions. `TypeKey` is its sharding key. |

`WorkflowEntity` has these private algorithm helpers:

| Helper | Responsibility |
| --- | --- |
| `makeTask` | Resolves frozen specialist, deterministic round IDs, pattern-specific context, and purpose-specific instruction into a durable `WorkflowTask`. |
| `purposeInstruction` | Supplies exact critic/risk envelopes, initial/revision proposal safety language, or generic contribution instruction. |
| `taskContext` | Selects prior contributions for synthesis/sequential stages or prior proposal/review evidence for a revision/reviewer. |
| `successfulAnswer`, `renderContributions`, `renderReviewFeedback` | Extract and render only successful durable evidence into a task prompt. |
| `taskEventsForStart` | Starts workers, first sequential stage, or round-one creator task depending on pattern. |
| `failureEvent` | Converts any recorded failed task into `WorkflowFailed`. Current policy has no coordinator-level retry/backoff or quorum fallback. |
| `proposalEvent` | Creates a revision-specific proposal from a successful creator/synthesizer/final-stage result. |
| `reviewLoopProgression` | Schedules missing reviewers, applies the all-ratings gate, starts a revision, or finishes at the cap. |
| `progressionEvents` | Pure-ish scheduling decision after results/assessments are folded, dispatching one of the three pattern algorithms. |
| `validatedAssessment`, `parseAssessment` | Parse a successful critic/risk answer into typed evidence or return a workflow-failing format error. |
| `toView` | Converts internal state into sorted `WorkflowView` task evidence. |

The coordinator validates `workflowId`, task ID, agent ID, delivery ID, and
specialist ID before recording a result. It persists a valid raw result and its
parsed assessment before sending the agent acknowledgement. A duplicate result
is acknowledged again without another event. On `RecoveryCompleted`, a
collaborating workflow redispatches every task lacking a recorded result.

### `runtime/AgentClient.scala`, `runtime/WorkflowClient.scala`, and `runtime/CequenceOpenAiGateway.scala`

| Type | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- |
| `AgentClient` and companion `apply` | Typed external facade for submit/query/delegate operations. | Uses cluster sharding `ask` with typed reply values; callers do not know shard placement. |
| `WorkflowClient` and companion `apply` | Typed external facade for start/view/approve/reject. | Uses cluster sharding `ask`. It does not authenticate `approver` or `reviewer`; an ingress must derive verified identity. |
| `CequenceOpenAiGateway` | Concrete node-shared `LlmGateway` using `openai-scala-client` and the application's Pekko materializer. | Converts canonical prompt roles to client messages; uses non-streaming completion; wraps non-fatal exceptions as retryable failure; closes service/engine on shutdown. It intentionally ignores `LlmRequest.externalWorld` and performs no MCP/tool calls. |

### `app/PlatformSettings.scala`

| Type | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- |
| `PlatformSettings` | Top-level parsed runtime configuration: agent settings, workflow settings, named external-world connections. | Is a runtime composition value, not an event. |
| `PlatformSettings.load` | HOCON parser and validator. | Parses connections, agent sets, tool policy, collaboration, approval settings, persistence/retry settings, and role placement before startup. |
| `PlatformSettings.parseExternalWorlds` | Private parser for `multiagent.external-worlds`. | Creates named `ExternalWorldConnection` values and validates kind/endpoint rules. |
| `parseAgentSets` | Private parser for `multiagent.agent-sets`. | Builds unique specialist map, validates referenced connection/policy, parses collaboration, and constructs immutable `AgentSetDefinition`. |
| `parseCollaboration` | Private pattern parser. | Supports exactly `parallel-synthesis`, `sequential`, and `proposal-review-loop`; validates rating 1–3. |
| `parseToolPolicy`, `validateConnection`, `validateBinding` | Private policy safety checks. | Disabled connections cannot grant tools; tool access requires at least one server; MCP kinds need endpoints. |
| `EnvironmentOverrides` | Deployment overlay factory. | Converts selected environment variables into safely quoted HOCON, parses CSV lists and ports, falls back to standard config, then resolves substitutions. |

### `app/PlatformBootstrap.scala`, `app/Main.scala`, and `app/BankProductDemo.scala`

| Type | Role and responsibility | Algorithm / key behavior |
| --- | --- | --- |
| `PlatformBootstrap` | Application composition root. | Resolves credential from `OPENAI_SCALA_CLIENT_API_KEY` then `OPENAI_API_KEY`; chooses Cequence or unavailable gateway; builds registry, starts agents/workflows, and closes gateway during coordinated shutdown. It currently installs no live external-world adapters. |
| `Main` | Standard service entry point. | Loads environment/settings, creates typed actor system with `Guardian`, and blocks until coordinated termination. |
| `Guardian` | Minimal top-level typed behavior. | Calls shared bootstrap then remains empty. |
| `BankProductDemo` | Local interactive console entry point for the bank-product scenario. | Parses `start`, optional workflow/set/input flags, reads UTF-8 fixture/file, verifies set exists, starts demo actor system, and awaits termination. |
| `BankProductDemo.Arguments` | CLI parsed values. | Holds workflow ID, set ID, and optional input path. |
| `BankProductDemo.DemoGuardian` (private) | Demo composition behavior. | Starts standard platform bootstrap and the console actor. |
| `BankProductDemo.DemoConsole` (private) | Typed console state machine. | Polls `WorkflowClient`, renders `WorkflowView`, reads console input asynchronously, and records `approve`, `reject`, or `quit`. It is a single-process unauthenticated demo adapter. |
| `DemoConsole.Command` and its variants (`Poll`, `Started`, `StartFailed`, `Viewed`, `ViewFailed`, `ConsoleInput`, `ApprovalRecorded`, `ApprovalFailed`) | Private console protocol. | Separates timer, ask, I/O, and approval callbacks into typed state-machine messages. |
| `DemoConsole.HumanDecision` (`Approve`, `Reject`, `Quit`) | Private parsed console intent. | `parseDecision` recognizes `approve <comment>`, `reject <feedback>`, and `quit`; default demo identity is `demo-product-governance`. |
| `BankProductReviewerUi` | Loopback browser entry point for the same bank-product scenario. | Parses workflow/set/input/loopback host/port, starts a local HTTP reviewer, starts or resumes the workflow, and records a fixed demo identity. It enforces a loopback host and is deliberately unauthenticated. |
| `BankProductReviewerUi.Arguments`, `ReviewGuardian` (private) | Browser-demo CLI values and composition behavior. | Holds the selected workflow/set/input/host/port; starts normal platform bootstrap, local reviewer server, workflow client, and coordinated shutdown cleanup. |
| `ReviewerWorkflowGateway` and companion | Narrow testable facade over `WorkflowClient`. | Exposes only `view`, `approve`, and `reject`, with fixed `demo-reviewer-ui` identity in the production adapter. |
| `LocalReviewerUiServer` and companion | Loopback-only JDK HTTP server for one configured workflow. | Serves dashboard/health routes and accepts form posts for approve/reject; uses typed gateway calls and preserves proposal-ID stale protection. |
| `ReviewerDashboardRenderer` | Pure escaped HTML renderer. | Produces proposal/source/configuration/review/raw-output/condition sections; derives latest round risk and critic conditions from persisted ratings without interpreting prose. |

## Algorithms and guarantees

### 1. Event-sourced command processing

Both persistent entities use the same conceptual algorithm:

```text
receive typed command
  -> inspect immutable state
  -> decide zero or more domain events / reply
  -> persist events
  -> fold each event through pure evolve(state, event)
  -> run post-persist effect (dispatch, invoke model, acknowledgement)
```

The event handler has no network, timer, or actor-routing side effect. This is
why recovery can reconstruct state deterministically. Post-persist effects may
run again after recovery; design them as idempotent or at-least-once safe.

### 2. Transcript compaction

For every added/updated turn, `AgentMemory`:

1. updates the turn map and order;
2. finds terminal IDs in chronological order;
3. retains only the newest `turnLimit` terminal IDs;
4. retains **all** pending turns regardless of that limit; and
5. removes all other turn records from the active projection.

`conversation(systemPrompt)` emits one system message, then each retained
pending user prompt or each retained terminal user/assistant pair. This is a
bounded active context, not deletion of journal history.

### 3. Collision-safe workflow scope

`WorkflowScopedIds` Base64-url encodes workflow and specialist components
before joining them. It then derives:

```text
agent ID    = workflow-agent.<workflow>.<specialist>
task ID     = workflow-task.<workflow>.<specialist>.<round>
turn ID     = workflow-turn.<workflow>.<specialist>.<round>
delivery ID = workflow-result.<workflow>.<specialist>.<round>
proposal ID = workflow-proposal.<workflow>.<revision>
```

The encoded components prevent ordinary delimiter collisions. A role therefore
uses the same agent ID across review rounds while task/result identities change
per round. This preserves problem-scoped creator history and prevents another
workflow's role with the same display name from sharing it.

### 4. Durable outbox and acknowledgement

The sender writes a `PendingDelivery` event before sending. The receiver
persists receipt/result before returning a typed acknowledgement. The sender
then persists the acknowledgement and removes the pending delivery. Retry timers
and recovery redrive outstanding entries.

This yields business-level at-least-once delivery. It does **not** guarantee
exactly-once LLM invocation, tool invocation, or remote provider operation.
Stable IDs and duplicate handling limit duplicate business state, but cannot
undo an already accepted external side effect.

### 5. Parallel synthesis progression

```text
schedule every worker
wait until every worker result is Succeeded
if synthesizer has no task: schedule synthesizer with workers' answers
else: turn synthesizer's successful result into proposal revision 1
```

The coordinator treats any failed specialist result as workflow failure, so it
does not synthesize an incomplete worker set.

### 6. Sequential progression

```text
schedule first configured stage
after a stage succeeds:
  find first unscheduled stage
  if all its predecessors succeeded: schedule it with prior answers
after every stage exists and succeeded:
  create proposal from final-stage answer
```

This is a linear predecessor barrier, not arbitrary dependency scheduling.

### 7. Proposal review loop progression

```text
start round 1; schedule creator InitialProposal
after creator r succeeds:
  schedule any missing two critics + risk reviewer for r
after every reviewer r succeeds:
  parse/persist every assessment
  if every rating >= configured threshold:
      persist RatingsAccepted and proposal r
  else if r < max rounds:
      start r + 1; schedule creator RevisedProposal with review feedback
  else:
      persist MaxRoundsReached and proposal r
```

Parsing accepts exactly one score-label line and a non-empty `JUSTIFICATION`.
It persists raw model result separately from extracted `ReviewAssessment`.
Malformed output leads to `WorkflowFailed`, avoiding an accidental passing
rating. The round cap does not approve a proposal; it escalates unresolved
evidence to a human.

### 8. Policy-scoped external-world access

```text
persisted binding -> registry bind -> scoped capability
tool discovery -> filter allowed server AND allowed tool
tool execution -> reject forbidden call -> rediscover exposed definition
               -> require matching approval if side effect -> raw adapter call
```

The registry resolves a connection separately on every node/recovery. It never
journals endpoint objects, credentials, or adapter instances. The current
gateway does not invoke this flow; the algorithm is implemented at the port
boundary for future tool-aware model integration.

### 9. Human approval state machine

```text
New -> Collaborating -> AwaitingHumanApproval -> Approved
                                            \-> Rejected
Collaborating -> Failed
```

Only a current proposal in `AwaitingHumanApproval` accepts a decision. A wrong
proposal ID returns `StaleProposal`; a terminal/nonproposal state returns
`NotAwaitingApproval`. The actor records strings for approver/reviewer but
does not authenticate them—an ingress must do that before invoking the client.

### 10. Configuration snapshot algorithm

At workflow start, the settings parser has already validated a named set. The
coordinator stores that full `AgentSetDefinition` in `WorkflowStarted`, then
uses the stored definition for all later task generation. This provides
configuration stability for prompts, models, declared capability, policies,
and topology. `WorkflowView.configuration` projects the stored revision and
review-loop values for the reviewer UI rather than rereading current HOCON. It
intentionally does not freeze live endpoint availability or adapter
implementation; those are deployment-local runtime concerns.

## Test classes and covered behavior

| Test class | Primary evidence |
| --- | --- |
| `AgentMemorySpec` | Pure event folding, conversation construction, terminal transcript bound, pending-turn retention, and durable peer outbox state. |
| `ExternalWorldSpec` | Missing-adapter fail-closed behavior, discovery filtering, server/tool deny rules, and side-effect approval requirement. |
| `AgentEntitySpec` | Persisted LLM callback, typed peer delivery/answer, specialist prompt/model/world propagation, and unavailable-world task failure. |
| `WorkflowEntitySpec` | Collision-safe scoped IDs, parallel synthesis, sequential gating, review-loop revision after low rating, threshold completion, and round-cap behavior. |
| `PlatformSettingsSpec` | Default set parsing, invalid MCP endpoint rejection, and the bank demo's two critics/risk reviewer/five-round configuration. |
| `ReviewerDashboardRendererSpec` | Persisted source/configuration rendering, raw review evidence, latest-round attention conditions, state-specific controls, and HTML escaping. |
| `LocalReviewerUiServerSpec` | Loopback dashboard response, form-based typed approval, redirect on success, and stale-proposal conflict behavior. |

These are deterministic unit/actor tests. They do not certify real model
responses, provider idempotency, PostgreSQL recovery, live MCP transport,
multi-node shard rebalance, credentials, or authenticated production ingress.
