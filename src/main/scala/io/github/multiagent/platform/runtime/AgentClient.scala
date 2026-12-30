package io.github.multiagent.platform.runtime

import io.github.multiagent.platform.domain.AgentCommand._
import io.github.multiagent.platform.domain._

import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.cluster.sharding.typed.scaladsl.ClusterSharding
import org.apache.pekko.util.Timeout

import scala.concurrent.Future

/**
  * Typed ingress facade for HTTP, gRPC, CLI, or another actor system. It keeps
  * callers independent of shard placement and exposes no untyped messages.
  */
final class AgentClient private (
    sharding: ClusterSharding
)(implicit timeout: Timeout) {

  def submit(agentId: AgentId, turnId: TurnId, prompt: String): Future[TurnSubmission] =
    ref(agentId).ask(replyTo => SubmitTurn(turnId, prompt, replyTo))

  def turn(agentId: AgentId, turnId: TurnId): Future[TurnView] =
    ref(agentId).ask(replyTo => GetTurn(turnId, replyTo))

  def memory(agentId: AgentId): Future[MemoryView] =
    ref(agentId).ask(replyTo => GetMemory(replyTo))

  def delegate(
      from: AgentId,
      to: AgentId,
      messageId: MessageId,
      body: String,
      correlationId: CorrelationId
  ): Future[DelegationSubmission] =
    ref(from).ask(replyTo => Delegate(to, messageId, body, correlationId, replyTo))

  private def ref(agentId: AgentId) =
    sharding.entityRefFor(AgentEntity.TypeKey, agentId.value)
}

object AgentClient {
  def apply(system: ActorSystem[_])(implicit timeout: Timeout): AgentClient =
    new AgentClient(ClusterSharding(system))
}
