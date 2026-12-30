package io.github.multiagent.platform.runtime

import io.github.multiagent.platform.domain.{AgentSetDefinition, AgentSetId, WorkflowCommand, WorkflowId}

import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.cluster.sharding.typed.scaladsl.{ClusterSharding, Entity}

import scala.concurrent.duration.FiniteDuration

/** Runtime-only settings for the sharded workflow coordinator. */
final case class WorkflowSettings(
    agentSets: Map[AgentSetId, AgentSetDefinition],
    snapshotEvery: Int,
    keepSnapshots: Int,
    taskRetryInterval: FiniteDuration,
    entityRole: Option[String]
) {
  require(agentSets.nonEmpty, "at least one configured agent set is required")
  require(snapshotEvery > 0, "workflow snapshot interval must be positive")
  require(keepSnapshots > 0, "workflow retained snapshot count must be positive")
  require(taskRetryInterval.length > 0, "workflow task retry interval must be positive")
}

object WorkflowSharding {
  def directory(system: ActorSystem[_]): WorkflowDirectory = {
    val sharding = ClusterSharding(system)
    new WorkflowDirectory {
      override def tell(workflowId: WorkflowId, command: WorkflowCommand): Unit =
        sharding.entityRefFor(WorkflowEntity.TypeKey, workflowId.value) ! command
    }
  }

  def start(
      system: ActorSystem[_],
      agentDirectory: AgentDirectory,
      settings: WorkflowSettings
  ): WorkflowDirectory = {
    val workflowDirectory = directory(system)
    val entity = Entity(WorkflowEntity.TypeKey) { entityContext =>
      WorkflowEntity(WorkflowId(entityContext.entityId), agentDirectory, settings)
    }.withStopMessage(WorkflowCommand.Stop)

    ClusterSharding(system).init(settings.entityRole.filter(_.nonEmpty).fold(entity)(entity.withRole))
    workflowDirectory
  }
}
