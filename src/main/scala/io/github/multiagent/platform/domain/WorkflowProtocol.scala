package io.github.multiagent.platform.domain

import org.apache.pekko.actor.typed.ActorRef

/** Typed public and agent-facing protocol for a durable problem workflow. */
sealed trait WorkflowCommand extends CborSerializable
object WorkflowCommand {
  final case class StartProblem(
      agentSetId: AgentSetId,
      problem: String,
      replyTo: ActorRef[WorkflowStartReply]
  ) extends WorkflowCommand

  final case class GetWorkflow(replyTo: ActorRef[WorkflowView]) extends WorkflowCommand

  /** Sent only by a specialist's durable result outbox. */
  final case class ReceiveTaskResult(result: WorkflowTaskResult) extends WorkflowCommand

  final case class ApproveProposal(
      proposalId: ProposalId,
      approver: String,
      comment: String,
      replyTo: ActorRef[HumanApprovalReply]
  ) extends WorkflowCommand

  final case class RejectProposal(
      proposalId: ProposalId,
      reviewer: String,
      feedback: String,
      replyTo: ActorRef[HumanApprovalReply]
  ) extends WorkflowCommand

  /** Internal periodic retry for task deliveries that have no durable result. */
  case object RetryPendingTasks extends WorkflowCommand

  /** Used by Cluster Sharding passivation. */
  case object Stop extends WorkflowCommand
}

sealed trait WorkflowStartReply extends CborSerializable
object WorkflowStartReply {
  final case class Accepted(workflowId: WorkflowId, agentSetId: AgentSetId) extends WorkflowStartReply
  final case class AlreadyKnown(workflowId: WorkflowId, status: WorkflowStatus) extends WorkflowStartReply
  final case class UnknownAgentSet(agentSetId: AgentSetId) extends WorkflowStartReply
  final case class InvalidProblem(reason: String) extends WorkflowStartReply
}

sealed trait HumanApprovalReply extends CborSerializable
object HumanApprovalReply {
  final case class Approved(proposalId: ProposalId) extends HumanApprovalReply
  final case class Rejected(proposalId: ProposalId) extends HumanApprovalReply
  final case class NotAwaitingApproval(status: WorkflowStatus) extends HumanApprovalReply
  final case class StaleProposal(expected: ProposalId) extends HumanApprovalReply
}

final case class WorkflowTaskView(
    taskId: WorkflowTaskId,
    specialistId: SpecialistId,
    outcome: Option[WorkflowTaskOutcome],
    round: Int = 1,
    purpose: WorkflowTaskPurpose = WorkflowTaskPurpose.Contribution,
    assessment: Option[ReviewAssessment] = None
) extends CborSerializable

/** Immutable configuration metadata projected from the workflow's persisted agent-set snapshot. */
final case class WorkflowConfigurationView(
    agentSetRevision: String,
    collaborationKind: String,
    maxReviewRounds: Option[Int] = None,
    minimumAcceptedRating: Option[ReviewRating] = None
) extends CborSerializable

/** A human-facing view; a proposal appears only after configured collaboration finishes. */
final case class WorkflowView(
    workflowId: WorkflowId,
    agentSetId: Option[AgentSetId],
    status: WorkflowStatus,
    proposal: Option[SolutionProposal],
    tasks: Vector[WorkflowTaskView],
    currentReviewRound: Int = 0,
    reviewLoopCompletion: Option[ReviewLoopCompletion] = None,
    /** Original persisted workflow input, for demo/reviewer evidence display. */
    sourceBrief: Option[String] = None,
    /** Persisted configuration metadata, never a reread of live deployment config. */
    configuration: Option[WorkflowConfigurationView] = None
) extends CborSerializable
