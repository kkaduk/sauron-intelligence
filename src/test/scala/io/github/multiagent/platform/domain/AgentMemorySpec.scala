package io.github.multiagent.platform.domain

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class AgentMemorySpec extends AnyFunSuite with Matchers {
  private val agent = AgentId("researcher")
  private val turn = TurnId("turn-1")

  test("event evolution records a completed turn in bounded agent memory") {
    val accepted = TurnRecord(
      id = turn,
      prompt = "Summarize typed actor protocols",
      origin = TurnOrigin.User,
      submittedAtEpochMillis = 1L,
      status = TurnStatus.Pending
    )

    val state = AgentMemory
      .evolve(AgentMemory.empty(turnLimit = 2), AgentEvent.TurnAccepted(accepted))
    val completed = AgentMemory.evolve(
      state,
      AgentEvent.ModelResponseRecorded(turn, "Use sealed ADTs and ActorRef[T].", "test-model")
    )

    completed.turn(turn).map(_.status) shouldBe
      Some(TurnStatus.Completed("Use sealed ADTs and ActorRef[T].", "test-model"))
    completed.conversation("system").map(_.role) shouldBe
      Vector(PromptRole.System, PromptRole.User, PromptRole.Assistant)
  }

  test("received work is deduplicated by a durable message id") {
    val message = AgentMessage(
      id = MessageId("message-1"),
      from = agent,
      body = "Review the architecture",
      correlationId = CorrelationId("correlation-1")
    )

    val state = AgentMemory.evolve(AgentMemory.empty(turnLimit = 2), AgentEvent.WorkReceived(message))

    state.receivedMessageIds should contain(message.id)
  }

  test("the memory projection retains only the configured recent terminal-turn window") {
    val first = TurnRecord(
      TurnId("turn-1"),
      "first",
      TurnOrigin.User,
      1L,
      TurnStatus.Pending
    )
    val second = TurnRecord(
      TurnId("turn-2"),
      "second",
      TurnOrigin.User,
      2L,
      TurnStatus.Pending
    )

    val state = Seq(first, second).foldLeft(AgentMemory.empty(turnLimit = 1)) { (memory, record) =>
      val accepted = AgentMemory.evolve(memory, AgentEvent.TurnAccepted(record))
      AgentMemory.evolve(
        accepted,
        AgentEvent.ModelResponseRecorded(record.id, s"${record.prompt} answer", "test-model")
      )
    }

    state.turnOrder shouldBe Vector(second.id)
    state.turn(first.id) shouldBe None
  }

  test("unresolved turns survive terminal history compaction") {
    val completed = TurnRecord(
      TurnId("completed"),
      "completed prompt",
      TurnOrigin.User,
      1L,
      TurnStatus.Pending
    )
    val pending = TurnRecord(
      TurnId("pending"),
      "pending prompt",
      TurnOrigin.User,
      2L,
      TurnStatus.Pending
    )

    val completedState = AgentMemory.evolve(
      AgentMemory.evolve(AgentMemory.empty(turnLimit = 1), AgentEvent.TurnAccepted(completed)),
      AgentEvent.ModelResponseRecorded(completed.id, "done", "test-model")
    )
    val state = AgentMemory.evolve(completedState, AgentEvent.TurnAccepted(pending))

    state.turnOrder shouldBe Vector(completed.id, pending.id)
    state.isPending(pending.id) shouldBe true
  }

  test("outbound work remains in the durable outbox until its recipient acknowledges it") {
    val recipient = AgentId("reviewer")
    val message = AgentMessage(
      id = MessageId("outbound-1"),
      from = agent,
      body = "Review the architecture",
      correlationId = CorrelationId("correlation-2")
    )

    val delegated = AgentMemory.evolve(
      AgentMemory.empty(turnLimit = 2),
      AgentEvent.WorkDelegated(recipient, message)
    )
    delegated.pendingDelivery(message.id) shouldBe
      Some(PendingDelivery.ToAgent(recipient, OutboundDelivery.Work(message)))

    val acknowledged = AgentMemory.evolve(
      delegated,
      AgentEvent.DeliveryAcknowledgedRecorded(message.id, recipient)
    )
    acknowledged.pendingDelivery(message.id) shouldBe None
    acknowledged.acknowledgedMessageIds should contain(message.id)
  }

  test("peer answers are queued in the durable outbox until acknowledged") {
    val recipient = AgentId("coordinator")
    val answer = PeerAnswer(
      messageId = MessageId("answer-1"),
      from = agent,
      body = "The review is complete.",
      correlationId = CorrelationId("correlation-3")
    )

    val state = AgentMemory.evolve(
      AgentMemory.empty(turnLimit = 2),
      AgentEvent.PeerAnswerQueued(recipient, answer)
    )

    state.pendingDelivery(answer.messageId) shouldBe
      Some(PendingDelivery.ToAgent(recipient, OutboundDelivery.Answer(answer)))
  }
}
