package io.github.multiagent.platform.domain

import org.apache.pekko.actor.typed.ActorRef

/**
  * The only messages that a sharded agent entity accepts. This ADT is also the
  * protocol used for agent-to-agent exchange through typed EntityRefs.
  */
sealed trait AgentCommand extends CborSerializable
object AgentCommand {
  final case class SubmitTurn(
      turnId: TurnId,
      prompt: String,
      replyTo: ActorRef[TurnSubmission]
  ) extends AgentCommand

  final case class GetTurn(turnId: TurnId, replyTo: ActorRef[TurnView]) extends AgentCommand
  final case class GetMemory(replyTo: ActorRef[MemoryView]) extends AgentCommand

  final case class Delegate(
      to: AgentId,
      messageId: MessageId,
      body: String,
      correlationId: CorrelationId,
      replyTo: ActorRef[DelegationSubmission]
  ) extends AgentCommand

  /** A durable workflow assignment with a frozen specialist capability. */
  final case class ExecuteTask(task: WorkflowTask) extends AgentCommand

  /** Sent by the workflow only after its result has been persisted. */
  final case class WorkflowResultAcknowledged(
      workflowId: WorkflowId,
      taskId: WorkflowTaskId,
      deliveryId: MessageId
  ) extends AgentCommand

  /** Sent only by another agent through the sharding directory. */
  final case class ReceiveWork(message: AgentMessage) extends AgentCommand
  final case class DeliveryAcknowledged(messageId: MessageId, by: AgentId) extends AgentCommand
  final case class ReceivePeerAnswer(answer: PeerAnswer) extends AgentCommand

  /** Internal messages created by `pipeToSelf`; never persisted. */
  final case class ModelCompleted(
      turnId: TurnId,
      result: Either[LlmFailure, LlmCompletion]
  ) extends AgentCommand

  /** Internal periodic retry for durable outbound peer deliveries. */
  case object RetryPendingDeliveries extends AgentCommand

  /** Used by sharding passivation. */
  case object Stop extends AgentCommand
}

sealed trait TurnSubmission extends CborSerializable
object TurnSubmission {
  final case class Accepted(turnId: TurnId) extends TurnSubmission
  final case class AlreadyKnown(turnId: TurnId, status: TurnStatus) extends TurnSubmission
}

sealed trait DelegationSubmission extends CborSerializable
object DelegationSubmission {
  final case class Accepted(messageId: MessageId, to: AgentId) extends DelegationSubmission
  final case class AlreadyKnown(messageId: MessageId, to: AgentId) extends DelegationSubmission
}

final case class TurnView(
    turnId: TurnId,
    status: Option[TurnStatus],
    prompt: Option[String]
) extends CborSerializable

final case class MemoryView(
    turns: Vector[TurnRecord],
    peerAnswers: Vector[PeerAnswer]
) extends CborSerializable

final case class LlmFailure(reason: String, retryable: Boolean) extends CborSerializable
final case class LlmCompletion(text: String, model: String) extends CborSerializable
