package io.github.multiagent.platform.runtime

import io.cequence.openaiscala.domain.{AssistantMessage, SystemMessage, UserMessage}
import io.cequence.openaiscala.domain.settings.CreateChatCompletionSettings
import io.cequence.openaiscala.service.OpenAIServiceFactory
import io.cequence.wsclient.service.ws.PlayWSClientEngine
import io.github.multiagent.platform.domain.{LlmCompletion, LlmFailure, PromptMessage, PromptRole}
import io.github.multiagent.platform.ports.{LlmGateway, LlmRequest}

import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.stream.{Materializer, SystemMaterializer}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/**
  * Node-local implementation of the LLM port using cequence-io's
  * openai-scala-client. It is shared by all agent entities on this node.
  */
final class CequenceOpenAiGateway(apiKey: String, system: ActorSystem[_])(
    implicit executionContext: ExecutionContext
)
    extends LlmGateway {

  /*
   * The client can otherwise make its own Pekko ActorSystem. Supplying this
   * materializer keeps its HTTP transport inside the application system, which
   * prevents a second system inheriting the cluster remoting configuration.
   */
  private implicit val materializer: Materializer =
    SystemMaterializer(system.classicSystem).materializer
  private val engine = new PlayWSClientEngine()
  private val service = OpenAIServiceFactory.withEngine(engine, apiKey)

  override def complete(request: LlmRequest): Future[Either[LlmFailure, LlmCompletion]] = {
    // This baseline intentionally uses the client's non-streaming chat API.
    // It does not translate model text into tool calls. A future tool-aware
    // gateway may use request.externalWorld, which is already policy-bound.
    val messages = request.messages.map(toClientMessage)
    service
      .createChatCompletion(
        messages = messages,
        settings = CreateChatCompletionSettings(model = request.model)
      )
      .map(response => Right(LlmCompletion(response.contentHead, request.model)))
      .recover { case NonFatal(error) =>
        Left(
          LlmFailure(
            reason = Option(error.getMessage).getOrElse(error.getClass.getSimpleName),
            retryable = true
          )
        )
      }
  }

  override def close(): Unit = {
    service.close()
    engine.close()
  }

  private def toClientMessage(message: PromptMessage) = message.role match {
    case PromptRole.System => SystemMessage(message.content)
    case PromptRole.User => UserMessage(message.content)
    case PromptRole.Assistant => AssistantMessage(message.content)
  }
}
