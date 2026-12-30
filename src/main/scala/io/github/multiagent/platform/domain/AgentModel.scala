package io.github.multiagent.platform.domain

import java.util.UUID

/** Marker for values that cross a Pekko boundary or enter the event journal. */
trait CborSerializable

final case class AgentId(value: String) extends CborSerializable {
  require(value.nonEmpty, "agent id must not be empty")
}

final case class TurnId(value: String) extends CborSerializable {
  require(value.nonEmpty, "turn id must not be empty")
}
object TurnId {
  def random(): TurnId = TurnId(UUID.randomUUID().toString)
}

final case class MessageId(value: String) extends CborSerializable {
  require(value.nonEmpty, "message id must not be empty")
}
object MessageId {
  def random(): MessageId = MessageId(UUID.randomUUID().toString)
}

final case class CorrelationId(value: String) extends CborSerializable {
  require(value.nonEmpty, "correlation id must not be empty")
}
object CorrelationId {
  def random(): CorrelationId = CorrelationId(UUID.randomUUID().toString)
}

sealed trait PromptRole extends CborSerializable
object PromptRole {
  case object System extends PromptRole
  case object User extends PromptRole
  case object Assistant extends PromptRole
}

final case class PromptMessage(role: PromptRole, content: String) extends CborSerializable

sealed trait TurnOrigin extends CborSerializable
object TurnOrigin {
  case object User extends TurnOrigin
  final case class Peer(agentId: AgentId, messageId: MessageId, correlationId: CorrelationId)
      extends TurnOrigin
  final case class Workflow(
      workflowId: WorkflowId,
      taskId: WorkflowTaskId,
      deliveryId: MessageId,
      specialistId: SpecialistId
  ) extends TurnOrigin
}

sealed trait TurnStatus extends CborSerializable
object TurnStatus {
  case object Pending extends TurnStatus
  final case class Completed(answer: String, model: String) extends TurnStatus
  final case class Failed(reason: String, retryable: Boolean) extends TurnStatus
}

final case class TurnRecord(
    id: TurnId,
    prompt: String,
    origin: TurnOrigin,
    submittedAtEpochMillis: Long,
    status: TurnStatus,
    capability: Option[SpecialistCapability] = None
) extends CborSerializable

final case class AgentMessage(
    id: MessageId,
    from: AgentId,
    body: String,
    correlationId: CorrelationId
) extends CborSerializable

final case class PeerAnswer(
    messageId: MessageId,
    from: AgentId,
    body: String,
    correlationId: CorrelationId
) extends CborSerializable

/** A typed payload waiting for acknowledgement from another logical agent. */
sealed trait OutboundDelivery extends CborSerializable {
  def messageId: MessageId
}
object OutboundDelivery {
  final case class Work(message: AgentMessage) extends OutboundDelivery {
    override val messageId: MessageId = message.id
  }

  final case class Answer(answer: PeerAnswer) extends OutboundDelivery {
    override val messageId: MessageId = answer.messageId
  }
}

/**
  * A durable outbound-delivery record. It contains stable identifiers rather
  * than an ActorRef so it can be replayed and routed again after relocation.
  */
sealed trait PendingDelivery extends CborSerializable {
  def deliveryId: MessageId
}
object PendingDelivery {
  final case class ToAgent(to: AgentId, payload: OutboundDelivery) extends PendingDelivery {
    override val deliveryId: MessageId = payload.messageId
  }

  final case class ToWorkflow(to: WorkflowId, result: WorkflowTaskResult) extends PendingDelivery {
    override val deliveryId: MessageId = result.deliveryId
  }
}

/**
  * Events are the durable, replayable memory contract for an agent.
  * They intentionally hold IDs and data, never ActorRefs or credentials.
  */
sealed trait AgentEvent extends CborSerializable
object AgentEvent {
  final case class TurnAccepted(turn: TurnRecord) extends AgentEvent
  final case class ModelResponseRecorded(turnId: TurnId, answer: String, model: String)
      extends AgentEvent
  final case class ModelInvocationFailed(turnId: TurnId, reason: String, retryable: Boolean)
      extends AgentEvent
  final case class WorkReceived(message: AgentMessage) extends AgentEvent
  final case class WorkDelegated(to: AgentId, message: AgentMessage) extends AgentEvent
  final case class DeliveryAcknowledgedRecorded(messageId: MessageId, by: AgentId) extends AgentEvent
  final case class PeerAnswerRecorded(answer: PeerAnswer) extends AgentEvent
  final case class PeerAnswerQueued(to: AgentId, answer: PeerAnswer) extends AgentEvent
  final case class WorkflowResultQueued(result: WorkflowTaskResult) extends AgentEvent
  final case class WorkflowResultDeliveryAcknowledged(deliveryId: MessageId) extends AgentEvent
}

/**
  * Pure, bounded projection of an agent's event stream. The journal is the
  * durable record; this value is the in-memory state reconstructed from it.
  */
final case class AgentMemory private (
    turns: Map[TurnId, TurnRecord],
    turnOrder: Vector[TurnId],
    receivedMessageIds: Set[MessageId],
    delegatedMessageIds: Set[MessageId],
    acknowledgedMessageIds: Set[MessageId],
    pendingDeliveries: Map[MessageId, PendingDelivery],
    peerAnswers: Vector[PeerAnswer],
    turnLimit: Int
) extends CborSerializable {

  def turn(turnId: TurnId): Option[TurnRecord] = turns.get(turnId)

  def isPending(turnId: TurnId): Boolean =
    turn(turnId).exists(_.status == TurnStatus.Pending)

  def pendingTurns: Vector[TurnRecord] =
    turnOrder.flatMap(turns.get).filter(_.status == TurnStatus.Pending)

  def pendingDelivery(messageId: MessageId): Option[PendingDelivery] =
    pendingDeliveries.get(messageId)

  def pendingOutboundDeliveries: Vector[PendingDelivery] =
    pendingDeliveries.values.toVector

  def conversation(systemPrompt: String): Vector[PromptMessage] = {
    val history = turnOrder.flatMap(turns.get).flatMap {
      case record if record.status == TurnStatus.Pending =>
        Vector(PromptMessage(PromptRole.User, record.prompt))
      case TurnRecord(_, prompt, _, _, TurnStatus.Completed(answer, _), _) =>
        Vector(
          PromptMessage(PromptRole.User, prompt),
          PromptMessage(PromptRole.Assistant, answer)
        )
      case _ => Vector.empty
    }

    PromptMessage(PromptRole.System, systemPrompt) +: history
  }

  private def addTurn(turn: TurnRecord): AgentMemory = {
    val unboundedOrder = turnOrder.filterNot(_ == turn.id) :+ turn.id
    val updatedTurns = turns.updated(turn.id, turn)
    val retainedTerminalIds = unboundedOrder.iterator
      .filter(id => updatedTurns.get(id).exists(_.status != TurnStatus.Pending))
      .toVector
      .takeRight(turnLimit)
      .toSet
    // A terminal transcript may be compacted, but an unresolved turn must
    // remain addressable until its model callback is durably recorded.
    val retainedOrder = unboundedOrder.filter { id =>
      updatedTurns.get(id).exists { record =>
        record.status == TurnStatus.Pending || retainedTerminalIds.contains(id)
      }
    }
    val retainedTurns = updatedTurns.filter {
      case (id, _) => retainedOrder.contains(id)
    }

    copy(turns = retainedTurns, turnOrder = retainedOrder)
  }
}

object AgentMemory {
  def empty(turnLimit: Int): AgentMemory = {
    require(turnLimit > 0, "turn limit must be positive")
    AgentMemory(
      turns = Map.empty,
      turnOrder = Vector.empty,
      receivedMessageIds = Set.empty,
      delegatedMessageIds = Set.empty,
      acknowledgedMessageIds = Set.empty,
      pendingDeliveries = Map.empty,
      peerAnswers = Vector.empty,
      turnLimit = turnLimit
    )
  }

  /** The functional core: one event deterministically produces the next state. */
  def evolve(state: AgentMemory, event: AgentEvent): AgentMemory = event match {
    case AgentEvent.TurnAccepted(turn) =>
      state.addTurn(turn)

    case AgentEvent.ModelResponseRecorded(turnId, answer, model) =>
      state.turn(turnId) match {
        case Some(turn) =>
          state.addTurn(turn.copy(status = TurnStatus.Completed(answer, model)))
        case None => state
      }

    case AgentEvent.ModelInvocationFailed(turnId, reason, retryable) =>
      state.turn(turnId) match {
        case Some(turn) =>
          state.addTurn(turn.copy(status = TurnStatus.Failed(reason, retryable)))
        case None => state
      }

    case AgentEvent.WorkReceived(message) =>
      state.copy(receivedMessageIds = state.receivedMessageIds + message.id)

    case AgentEvent.WorkDelegated(to, message) =>
      state.copy(
        delegatedMessageIds = state.delegatedMessageIds + message.id,
        pendingDeliveries = state.pendingDeliveries.updated(
          message.id,
          PendingDelivery.ToAgent(to, OutboundDelivery.Work(message))
        )
      )

    case AgentEvent.DeliveryAcknowledgedRecorded(messageId, by) =>
      state.pendingDelivery(messageId) match {
        case Some(PendingDelivery.ToAgent(to, _)) if to == by =>
          state.copy(
            acknowledgedMessageIds = state.acknowledgedMessageIds + messageId,
            pendingDeliveries = state.pendingDeliveries - messageId
          )
        case _ => state
      }

    case AgentEvent.PeerAnswerRecorded(answer) =>
      state.copy(peerAnswers = (state.peerAnswers :+ answer).takeRight(state.turnLimit))

    case AgentEvent.PeerAnswerQueued(to, answer) =>
      state.copy(
        pendingDeliveries = state.pendingDeliveries.updated(
          answer.messageId,
          PendingDelivery.ToAgent(to, OutboundDelivery.Answer(answer))
        )
      )

    case AgentEvent.WorkflowResultQueued(result) =>
      state.copy(
        pendingDeliveries = state.pendingDeliveries.updated(
          result.deliveryId,
          PendingDelivery.ToWorkflow(result.workflowId, result)
        )
      )

    case AgentEvent.WorkflowResultDeliveryAcknowledged(deliveryId) =>
      state.pendingDelivery(deliveryId) match {
        case Some(PendingDelivery.ToWorkflow(_, _)) =>
          state.copy(pendingDeliveries = state.pendingDeliveries - deliveryId)
        case _ => state
      }
  }
}
