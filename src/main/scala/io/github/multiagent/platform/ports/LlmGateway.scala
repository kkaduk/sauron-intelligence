package io.github.multiagent.platform.ports

import io.github.multiagent.platform.domain._

import scala.concurrent.Future

final case class LlmRequest(
    agentId: AgentId,
    turnId: TurnId,
    model: String,
    messages: Vector[PromptMessage],
    /**
      * A node-local, policy-bound capability for tool-aware model adapters.
      * It is not an actor message or persisted value. The supplied Cequence
      * chat-completion adapter intentionally performs no tool calls.
      */
    externalWorld: Option[ScopedExternalWorld] = None
)

/**
  * Effect boundary for model access. The actor never blocks on this operation;
  * it turns its Future back into a typed command with `pipeToSelf`.
  */
trait LlmGateway {
  def complete(request: LlmRequest): Future[Either[LlmFailure, LlmCompletion]]
  def close(): Unit = ()
}

object LlmGateway {
  def unavailable(reason: String): LlmGateway =
    new LlmGateway {
      override def complete(
          request: LlmRequest
      ): Future[Either[LlmFailure, LlmCompletion]] =
        Future.successful(Left(LlmFailure(reason, retryable = false)))
    }
}
