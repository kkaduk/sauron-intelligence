package io.github.multiagent.platform.app

import io.github.multiagent.platform.ports.{ExternalWorldRegistry, LlmGateway}
import io.github.multiagent.platform.runtime.{AgentSharding, CequenceOpenAiGateway, WorkflowSharding}

import org.apache.pekko.Done
import org.apache.pekko.actor.CoordinatedShutdown
import org.apache.pekko.actor.typed.scaladsl.ActorContext

import scala.concurrent.{ExecutionContext, Future}

/** Shared application bootstrap for the service node and the local demo console. */
object PlatformBootstrap {
  def start(context: ActorContext[_], settings: PlatformSettings): Unit = {
    implicit val executionContext: ExecutionContext = context.executionContext

    val llm = credentialFrom(sys.env)
      .map(key => new CequenceOpenAiGateway(key, context.system))
      .getOrElse(
        LlmGateway.unavailable(
          "Set OPENAI_SCALA_CLIENT_API_KEY (or OPENAI_API_KEY) before submitting a turn"
        )
      )

    val externalWorlds = ExternalWorldRegistry.configured(
      settings.externalWorlds,
      executionContext = executionContext
    )
    val workflowDirectory = WorkflowSharding.directory(context.system)
    val agentDirectory = AgentSharding.start(
      context.system,
      llm,
      settings.agent,
      workflowDirectory,
      externalWorlds
    )
    WorkflowSharding.start(context.system, agentDirectory, settings.workflow)
    registerGatewayShutdown(context.system, llm)

    context.log.info(
      "Multiagent platform started; agent entities use model [{}], role [{}], and [{}] agent sets",
      settings.agent.model,
      settings.agent.entityRole.getOrElse("any"),
      Int.box(settings.workflow.agentSets.size)
    )
  }

  private def credentialFrom(environment: Map[String, String]): Option[String] =
    environment.get("OPENAI_SCALA_CLIENT_API_KEY").filter(_.nonEmpty)
      .orElse(environment.get("OPENAI_API_KEY").filter(_.nonEmpty))

  private def registerGatewayShutdown(system: org.apache.pekko.actor.typed.ActorSystem[_], llm: LlmGateway): Unit = {
    CoordinatedShutdown(system).addTask(
      CoordinatedShutdown.PhaseBeforeActorSystemTerminate,
      "close-openai-scala-client"
    ) { () =>
      llm.close()
      Future.successful(Done)
    }
  }
}
