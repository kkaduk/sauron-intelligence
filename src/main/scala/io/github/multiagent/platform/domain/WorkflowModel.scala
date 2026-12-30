package io.github.multiagent.platform.domain

import io.github.multiagent.platform.ports.ToolPolicy

import java.nio.charset.StandardCharsets
import java.util.Base64
import java.util.UUID

/** Stable identifier for one durable, human-governed problem-solving run. */
final case class WorkflowId(value: String) extends CborSerializable {
  require(value.nonEmpty, "workflow id must not be empty")
}
object WorkflowId {
  def random(): WorkflowId = WorkflowId(UUID.randomUUID().toString)
}

final case class AgentSetId(value: String) extends CborSerializable {
  require(value.nonEmpty, "agent-set id must not be empty")
}

final case class SpecialistId(value: String) extends CborSerializable {
  require(value.nonEmpty, "specialist id must not be empty")
}

final case class WorkflowTaskId(value: String) extends CborSerializable {
  require(value.nonEmpty, "workflow task id must not be empty")
}

final case class ProposalId(value: String) extends CborSerializable {
  require(value.nonEmpty, "proposal id must not be empty")
}
object ProposalId {
  def random(): ProposalId = ProposalId(UUID.randomUUID().toString)
}

/**
  * Stable, injective IDs for specialist entities and their workflow messages.
  *
  * Workflow and specialist identifiers are configuration/user input and may
  * contain delimiters. URL-safe Base64 has no `.` character, so independently
  * encoded components joined with `.` cannot collide or escape their scope.
  */
object WorkflowScopedIds {
  private val encoder = Base64.getUrlEncoder.withoutPadding()

  private def encoded(value: String): String =
    encoder.encodeToString(value.getBytes(StandardCharsets.UTF_8))

  private def scope(workflowId: WorkflowId, specialistId: SpecialistId): String =
    s"${encoded(workflowId.value)}.${encoded(specialistId.value)}"

  private def roundScope(
      workflowId: WorkflowId,
      specialistId: SpecialistId,
      round: Int
  ): String = {
    require(round > 0, "workflow round must be positive")
    s"${scope(workflowId, specialistId)}.$round"
  }

  def agentId(workflowId: WorkflowId, specialistId: SpecialistId): AgentId =
    AgentId(s"workflow-agent.${scope(workflowId, specialistId)}")

  def taskId(
      workflowId: WorkflowId,
      specialistId: SpecialistId,
      round: Int = 1
  ): WorkflowTaskId =
    WorkflowTaskId(s"workflow-task.${roundScope(workflowId, specialistId, round)}")

  def turnId(workflowId: WorkflowId, specialistId: SpecialistId, round: Int = 1): TurnId =
    TurnId(s"workflow-turn.${roundScope(workflowId, specialistId, round)}")

  def deliveryId(workflowId: WorkflowId, specialistId: SpecialistId, round: Int = 1): MessageId =
    MessageId(s"workflow-result.${roundScope(workflowId, specialistId, round)}")

  def proposalId(workflowId: WorkflowId, revision: Int): ProposalId = {
    require(revision > 0, "proposal revision must be positive")
    ProposalId(s"workflow-proposal.${encoded(workflowId.value)}.$revision")
  }
}

final case class ExternalWorldConnectionId(value: String) extends CborSerializable {
  require(value.nonEmpty, "external-world connection id must not be empty")
}

/**
  * Persisted capability snapshot for a specialist. It deliberately stores the
  * connection id and tool policy, never a credential, actor ref, or live MCP
  * client.
  */
final case class ExternalWorldBinding(
    connectionId: ExternalWorldConnectionId,
    toolPolicy: ToolPolicy
) extends CborSerializable

final case class SpecialistCapability(
    id: SpecialistId,
    systemPrompt: String,
    model: String,
    externalWorld: ExternalWorldBinding,
    capabilities: Set[String]
) extends CborSerializable {
  require(systemPrompt.nonEmpty, "specialist system prompt must not be empty")
  require(model.nonEmpty, "specialist model must not be empty")
}

sealed trait CollaborationPattern extends CborSerializable {
  def participants: Vector[SpecialistId]
}
object CollaborationPattern {
  /** Independently gather worker contributions, then give them to a synthesizer. */
  final case class ParallelSynthesis(
      workers: Vector[SpecialistId],
      synthesizer: SpecialistId
  ) extends CollaborationPattern {
    require(workers.nonEmpty, "parallel collaboration needs at least one worker")
    require(workers.distinct.size == workers.size, "parallel workers must be unique")
    require(!workers.contains(synthesizer), "synthesizer must be a dedicated specialist")

    override val participants: Vector[SpecialistId] = workers :+ synthesizer
  }

  /** Feed each completed contribution into the next configured specialist. */
  final case class Sequential(stages: Vector[SpecialistId]) extends CollaborationPattern {
    require(stages.nonEmpty, "sequential collaboration needs at least one stage")
    require(stages.distinct.size == stages.size, "sequential stages must be unique")

    override val participants: Vector[SpecialistId] = stages
  }

  /**
    * Creates a draft, obtains two independent critiques plus a risk review,
    * and lets the creator revise the draft until the configured review gate
    * passes or the bounded number of rounds is reached.
    *
    * Ratings make a proposal eligible for a human decision only. They never
    * approve it or authorize a product launch.
    */
  final case class ProposalReviewLoop(
      creator: SpecialistId,
      critics: Vector[SpecialistId],
      riskReviewer: SpecialistId,
      maxReviewRounds: Int,
      minimumAcceptedRating: ReviewRating
  ) extends CollaborationPattern {
    require(critics.size == 2, "proposal review loop requires exactly two critics")
    require(critics.distinct.size == critics.size, "proposal review loop critics must be unique")
    require(!critics.contains(creator), "proposal creator must not also be a critic")
    require(riskReviewer != creator, "proposal risk reviewer must be distinct from creator")
    require(!critics.contains(riskReviewer), "proposal risk reviewer must be distinct from critics")
    require(maxReviewRounds > 0, "proposal review loop needs at least one round")

    override val participants: Vector[SpecialistId] =
      Vector(creator) ++ critics :+ riskReviewer
  }
}

/** Three-level review signal used by the bounded proposal-review loop. */
sealed trait ReviewRating extends CborSerializable {
  def value: Int
}
object ReviewRating {
  case object NotAccepted extends ReviewRating {
    override val value: Int = 1
  }
  case object Moderate extends ReviewRating {
    override val value: Int = 2
  }
  case object Accepted extends ReviewRating {
    override val value: Int = 3
  }

  def fromInt(value: Int): Option[ReviewRating] = value match {
    case 1 => Some(NotAccepted)
    case 2 => Some(Moderate)
    case 3 => Some(Accepted)
    case _ => None
  }
}

/** Typed, durable extraction from a critic or risk-review response. */
final case class ReviewAssessment(rating: ReviewRating, justification: String) extends CborSerializable {
  require(justification.trim.nonEmpty, "review justification must not be empty")
}

sealed trait WorkflowTaskPurpose extends CborSerializable
object WorkflowTaskPurpose {
  /** Existing one-pass collaboration patterns. */
  case object Contribution extends WorkflowTaskPurpose
  case object InitialProposal extends WorkflowTaskPurpose
  case object RevisedProposal extends WorkflowTaskPurpose
  case object Critique extends WorkflowTaskPurpose
  case object RiskAssessment extends WorkflowTaskPurpose
}

sealed trait ReviewLoopCompletion extends CborSerializable
object ReviewLoopCompletion {
  /** Every critic and the risk review reached the configured threshold. */
  case object RatingsAccepted extends ReviewLoopCompletion
  /** The latest draft still has a non-passing review after the final round. */
  case object MaxRoundsReached extends ReviewLoopCompletion
}

final case class HumanApprovalPolicy(required: Boolean = true) extends CborSerializable {
  require(required, "solution-producing agent sets must require human approval")
}

/**
  * A resolved, versioned configuration snapshot. A workflow persists this at
  * creation, so a later configuration rollout affects only new workflows.
  */
final case class AgentSetDefinition(
    id: AgentSetId,
    revision: String,
    specialists: Map[SpecialistId, SpecialistCapability],
    collaboration: CollaborationPattern,
    approval: HumanApprovalPolicy
) extends CborSerializable {
  require(revision.nonEmpty, "agent-set revision must not be empty")
  require(specialists.nonEmpty, "agent set needs at least one specialist")
  require(
    collaboration.participants.forall(specialists.contains),
    "collaboration references an unknown specialist"
  )
}

/** Durable assignment delivered to one problem-scoped specialist entity. */
final case class WorkflowTask(
    id: WorkflowTaskId,
    workflowId: WorkflowId,
    turnId: TurnId,
    deliveryId: MessageId,
    agentId: AgentId,
    specialist: SpecialistCapability,
    prompt: String,
    round: Int = 1,
    purpose: WorkflowTaskPurpose = WorkflowTaskPurpose.Contribution
) extends CborSerializable {
  require(round > 0, "workflow task round must be positive")
}

sealed trait WorkflowTaskOutcome extends CborSerializable
object WorkflowTaskOutcome {
  final case class Succeeded(answer: String, model: String) extends WorkflowTaskOutcome
  final case class Failed(reason: String, retryable: Boolean) extends WorkflowTaskOutcome
}

/** Result that travels from an agent to its workflow through a durable outbox. */
final case class WorkflowTaskResult(
    workflowId: WorkflowId,
    taskId: WorkflowTaskId,
    deliveryId: MessageId,
    agentId: AgentId,
    specialistId: SpecialistId,
    outcome: WorkflowTaskOutcome
) extends CborSerializable

final case class SolutionProposal(
    id: ProposalId,
    text: String,
    model: String,
    createdAtEpochMillis: Long,
    revision: Int = 1
) extends CborSerializable {
  require(revision > 0, "proposal revision must be positive")
}

sealed trait WorkflowStatus extends CborSerializable
object WorkflowStatus {
  case object New extends WorkflowStatus
  case object Collaborating extends WorkflowStatus
  case object AwaitingHumanApproval extends WorkflowStatus
  final case class Approved(approver: String, comment: String) extends WorkflowStatus
  final case class Rejected(reviewer: String, feedback: String) extends WorkflowStatus
  final case class Failed(reason: String) extends WorkflowStatus
}

sealed trait WorkflowEvent extends CborSerializable
object WorkflowEvent {
  final case class WorkflowStarted(
      problem: String,
      agentSet: AgentSetDefinition,
      startedAtEpochMillis: Long
  ) extends WorkflowEvent
  final case class TaskScheduled(task: WorkflowTask) extends WorkflowEvent
  final case class TaskResultRecorded(result: WorkflowTaskResult) extends WorkflowEvent
  final case class ReviewRoundStarted(round: Int) extends WorkflowEvent {
    require(round > 0, "review round must be positive")
  }
  final case class ReviewAssessmentRecorded(
      taskId: WorkflowTaskId,
      assessment: ReviewAssessment
  ) extends WorkflowEvent
  final case class ReviewLoopCompleted(reason: ReviewLoopCompletion) extends WorkflowEvent
  final case class WorkflowFailed(reason: String) extends WorkflowEvent
  final case class ProposalCreated(proposal: SolutionProposal) extends WorkflowEvent
  final case class ProposalApproved(
      proposalId: ProposalId,
      approver: String,
      comment: String
  ) extends WorkflowEvent
  final case class ProposalRejected(
      proposalId: ProposalId,
      reviewer: String,
      feedback: String
  ) extends WorkflowEvent
}

/** Pure, replayable workflow memory; specialist transcript memory stays in agents. */
final case class WorkflowState(
    problem: Option[String],
    agentSet: Option[AgentSetDefinition],
    tasks: Map[WorkflowTaskId, WorkflowTask],
    results: Map[WorkflowTaskId, WorkflowTaskResult],
    assessments: Map[WorkflowTaskId, ReviewAssessment],
    currentReviewRound: Int,
    reviewLoopCompletion: Option[ReviewLoopCompletion],
    proposal: Option[SolutionProposal],
    status: WorkflowStatus
) extends CborSerializable {

  def taskFor(specialistId: SpecialistId): Option[WorkflowTask] =
    tasks.valuesIterator.filter(_.specialist.id == specialistId).toVector.sortBy(_.round).lastOption

  def taskFor(specialistId: SpecialistId, round: Int): Option[WorkflowTask] =
    tasks.valuesIterator.find(task => task.specialist.id == specialistId && task.round == round)

  def resultFor(specialistId: SpecialistId): Option[WorkflowTaskResult] =
    taskFor(specialistId).flatMap(task => results.get(task.id))

  def resultFor(specialistId: SpecialistId, round: Int): Option[WorkflowTaskResult] =
    taskFor(specialistId, round).flatMap(task => results.get(task.id))

  def assessmentFor(specialistId: SpecialistId, round: Int): Option[ReviewAssessment] =
    taskFor(specialistId, round).flatMap(task => assessments.get(task.id))

  def pendingTasks: Vector[WorkflowTask] =
    tasks.valuesIterator.filterNot(task => results.contains(task.id)).toVector

  def isStarted: Boolean = problem.nonEmpty
}

object WorkflowState {
  val empty: WorkflowState =
    WorkflowState(
      problem = None,
      agentSet = None,
      tasks = Map.empty,
      results = Map.empty,
      assessments = Map.empty,
      currentReviewRound = 0,
      reviewLoopCompletion = None,
      proposal = None,
      status = WorkflowStatus.New
    )

  def evolve(state: WorkflowState, event: WorkflowEvent): WorkflowState = event match {
    case WorkflowEvent.WorkflowStarted(problem, agentSet, _) =>
      state.copy(problem = Some(problem), agentSet = Some(agentSet), status = WorkflowStatus.Collaborating)

    case WorkflowEvent.TaskScheduled(task) =>
      state.copy(tasks = state.tasks.updated(task.id, task))

    case WorkflowEvent.TaskResultRecorded(result) =>
      state.copy(results = state.results.updated(result.taskId, result))

    case WorkflowEvent.ReviewRoundStarted(round) =>
      state.copy(currentReviewRound = round)

    case WorkflowEvent.ReviewAssessmentRecorded(taskId, assessment) =>
      state.copy(assessments = state.assessments.updated(taskId, assessment))

    case WorkflowEvent.ReviewLoopCompleted(reason) =>
      state.copy(reviewLoopCompletion = Some(reason))

    case WorkflowEvent.WorkflowFailed(reason) =>
      state.copy(status = WorkflowStatus.Failed(reason))

    case WorkflowEvent.ProposalCreated(proposal) =>
      state.copy(proposal = Some(proposal), status = WorkflowStatus.AwaitingHumanApproval)

    case WorkflowEvent.ProposalApproved(_, approver, comment) =>
      state.copy(status = WorkflowStatus.Approved(approver, comment))

    case WorkflowEvent.ProposalRejected(_, reviewer, feedback) =>
      state.copy(status = WorkflowStatus.Rejected(reviewer, feedback))
  }
}
