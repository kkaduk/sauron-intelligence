package io.github.multiagent.platform.runtime

import io.github.multiagent.platform.domain.{AgentCommand, AgentId}
import io.github.multiagent.platform.ports.{ExternalWorldRegistry, LlmGateway}

import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.cluster.sharding.typed.scaladsl.{ClusterSharding, Entity}

import scala.concurrent.duration.FiniteDuration

/** Runtime-only settings; durable state never depends on a local node setting. */
final case class AgentSettings(
    model: String,
    systemPrompt: String,
    memoryTurnLimit: Int,
    snapshotEvery: Int,
    keepSnapshots: Int,
    deliveryRetryInterval: FiniteDuration,
    entityRole: Option[String]
) {
  require(model.nonEmpty, "model must not be empty")
  require(memoryTurnLimit > 0, "memory turn limit must be positive")
  require(snapshotEvery > 0, "snapshot interval must be positive")
  require(keepSnapshots > 0, "number of retained snapshots must be positive")
  require(deliveryRetryInterval.length > 0, "delivery retry interval must be positive")
}

/** A stable typed address for one agent, independent of the current cluster node. */
trait AgentDirectory {
  def tell(agentId: AgentId, command: AgentCommand): Unit
}

object AgentSharding {
  def start(
      system: ActorSystem[_],
      llm: LlmGateway,
      settings: AgentSettings,
      workflowDirectory: WorkflowDirectory = WorkflowDirectory.unavailable,
      externalWorlds: ExternalWorldRegistry = ExternalWorldRegistry.empty
  ): AgentDirectory = {
    val sharding = ClusterSharding(system)
    val directory = new AgentDirectory {
      override def tell(agentId: AgentId, command: AgentCommand): Unit =
        sharding.entityRefFor(AgentEntity.TypeKey, agentId.value) ! command
    }

    val entity = Entity(AgentEntity.TypeKey) { entityContext =>
      AgentEntity(
        AgentId(entityContext.entityId),
        llm,
        directory,
        settings,
        workflowDirectory,
        externalWorlds
      )
    }.withStopMessage(AgentCommand.Stop)

    sharding.init(settings.entityRole.filter(_.nonEmpty).fold(entity)(entity.withRole))
    directory
  }
}
