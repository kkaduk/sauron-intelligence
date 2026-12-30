package io.github.multiagent.platform.app

import com.typesafe.config.{Config, ConfigFactory}
import io.github.multiagent.platform.domain.CollaborationPattern.{ParallelSynthesis, ProposalReviewLoop, Sequential}
import io.github.multiagent.platform.domain._
import io.github.multiagent.platform.ports.{ExternalWorldConnection, ToolPolicy}
import io.github.multiagent.platform.runtime.{AgentSettings, WorkflowSettings}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try

final case class PlatformSettings(
    agent: AgentSettings,
    workflow: WorkflowSettings,
    externalWorlds: Map[ExternalWorldConnectionId, ExternalWorldConnection]
)

object PlatformSettings {
  def load(config: Config): PlatformSettings = {
    val root = config.getConfig("multiagent")
    val externalWorlds = parseExternalWorlds(root)
    val agentSets = parseAgentSets(root, externalWorlds)
    PlatformSettings(
      agent = AgentSettings(
        model = root.getString("llm.model"),
        systemPrompt = root.getString("agent.system-prompt"),
        memoryTurnLimit = root.getInt("agent.memory-turn-limit"),
        snapshotEvery = root.getInt("persistence.snapshot-every"),
        keepSnapshots = root.getInt("persistence.keep-snapshots"),
        deliveryRetryInterval = root.getDuration("agent.delivery-retry-interval").toMillis.millis,
        entityRole = Option(root.getString("cluster.entity-role")).filter(_.nonEmpty)
      ),
      workflow = WorkflowSettings(
        agentSets = agentSets,
        snapshotEvery = root.getInt("workflow.snapshot-every"),
        keepSnapshots = root.getInt("workflow.keep-snapshots"),
        taskRetryInterval = root.getDuration("workflow.task-retry-interval").toMillis.millis,
        entityRole = Option(root.getString("workflow.entity-role")).filter(_.nonEmpty)
      ),
      externalWorlds = externalWorlds
    )
  }

  private def parseExternalWorlds(
      root: Config
  ): Map[ExternalWorldConnectionId, ExternalWorldConnection] = {
    val configured = root.getConfig("external-worlds")
    configured.root().keySet().asScala.toVector.map { id =>
      val connection = configured.getConfig(id)
      val connectionId = ExternalWorldConnectionId(id)
      val parsed = ExternalWorldConnection(
        id = connectionId,
        kind = connection.getString("kind"),
        endpoint = optionalString(connection, "endpoint"),
        description = optionalString(connection, "description").getOrElse("")
      )
      validateConnection(parsed)
      connectionId -> parsed
    }.toMap
  }

  private def parseAgentSets(
      root: Config,
      knownConnections: Map[ExternalWorldConnectionId, ExternalWorldConnection]
  ): Map[AgentSetId, AgentSetDefinition] = {
    val configured = root.getConfig("agent-sets")
    configured.root().keySet().asScala.toVector.map { id =>
      val setConfig = configured.getConfig(id)
      val specialists = setConfig.getConfigList("specialists").asScala.toVector.map { specialistConfig =>
        val specialistId = SpecialistId(specialistConfig.getString("id"))
        val connectionId = ExternalWorldConnectionId(specialistConfig.getString("external-world"))
        val connection = knownConnections.getOrElse(
          connectionId,
          throw new IllegalArgumentException(
            s"specialist ${specialistId.value} references unknown external world ${connectionId.value}"
          )
        )
        val policy = parseToolPolicy(specialistConfig, connectionId)
        validateBinding(specialistId, connection, policy)
        specialistId -> SpecialistCapability(
          id = specialistId,
          systemPrompt = specialistConfig.getString("system-prompt"),
          model = specialistConfig.getString("model"),
          externalWorld = ExternalWorldBinding(connectionId, policy),
          capabilities = stringSet(specialistConfig, "capabilities")
        )
      }
      val specialistIds = specialists.map(_._1)
      require(
        specialistIds.distinct.size == specialistIds.size,
        s"agent set $id contains duplicate specialist ids"
      )
      val collaboration = parseCollaboration(setConfig.getConfig("collaboration"))
      val approvalConfig = setConfig.getConfig("human-approval")
      val definition = AgentSetDefinition(
        id = AgentSetId(id),
        revision = setConfig.getString("revision"),
        specialists = specialists.toMap,
        collaboration = collaboration,
        approval = HumanApprovalPolicy(approvalConfig.getBoolean("required"))
      )
      definition.id -> definition
    }.toMap
  }

  private def parseCollaboration(config: Config): CollaborationPattern =
    config.getString("kind") match {
      case "parallel-synthesis" =>
        ParallelSynthesis(
          workers = stringVector(config, "workers").map(SpecialistId.apply),
          synthesizer = SpecialistId(config.getString("synthesizer"))
        )
      case "sequential" =>
        Sequential(stringVector(config, "stages").map(SpecialistId.apply))
      case "proposal-review-loop" =>
        val minimumAcceptedRating = config.getInt("minimum-accepted-rating")
        ProposalReviewLoop(
          creator = SpecialistId(config.getString("creator")),
          critics = stringVector(config, "critics").map(SpecialistId.apply),
          riskReviewer = SpecialistId(config.getString("risk-reviewer")),
          maxReviewRounds = config.getInt("max-review-rounds"),
          minimumAcceptedRating = ReviewRating.fromInt(minimumAcceptedRating).getOrElse(
            throw new IllegalArgumentException(
              s"proposal-review-loop minimum-accepted-rating must be 1, 2, or 3; got $minimumAcceptedRating"
            )
          )
        )
      case other =>
        throw new IllegalArgumentException(s"unsupported collaboration pattern: $other")
    }

  private def parseToolPolicy(
      specialistConfig: Config,
      connectionId: ExternalWorldConnectionId
  ): ToolPolicy = {
    if (!specialistConfig.hasPath("tool-policy")) {
      ToolPolicy(
        allowedServers = Set(connectionId.value),
        allowedTools = Set.empty,
        sideEffectsRequireApproval = true
      )
    } else {
      val policy = specialistConfig.getConfig("tool-policy")
      ToolPolicy(
        allowedServers = stringSet(policy, "allowed-servers"),
        allowedTools = stringSet(policy, "allowed-tools"),
        sideEffectsRequireApproval = policy.getBoolean("side-effects-require-approval")
      )
    }
  }

  private def validateConnection(connection: ExternalWorldConnection): Unit = {
    require(
      connection.kind == "disabled" || connection.kind.startsWith("mcp-"),
      s"unsupported external-world connection kind: ${connection.kind}"
    )
    if (connection.kind.startsWith("mcp-"))
      require(
        connection.endpoint.exists(_.nonEmpty),
        s"MCP external-world connection ${connection.id.value} requires an endpoint"
      )
    if (connection.kind == "disabled")
      require(
        connection.endpoint.forall(_.isEmpty),
        s"disabled external-world connection ${connection.id.value} must not define an endpoint"
      )
  }

  private def validateBinding(
      specialistId: SpecialistId,
      connection: ExternalWorldConnection,
      policy: ToolPolicy
  ): Unit = {
    if (connection.kind == "disabled")
      require(
        policy.allowedServers.isEmpty && policy.allowedTools.isEmpty,
        s"specialist ${specialistId.value} cannot allow tools on disabled connection ${connection.id.value}"
      )
    if (policy.allowedTools.nonEmpty)
      require(
        policy.allowedServers.nonEmpty,
        s"specialist ${specialistId.value} allows tools but no tool servers"
      )
  }

  private def stringVector(config: Config, path: String): Vector[String] =
    config.getStringList(path).asScala.toVector

  private def stringSet(config: Config, path: String): Set[String] =
    if (config.hasPath(path)) stringVector(config, path).toSet else Set.empty

  private def optionalString(config: Config, path: String): Option[String] =
    if (config.hasPath(path)) Option(config.getString(path)).filter(_.nonEmpty) else None
}

/** Turns deployment-friendly environment variables into a safe HOCON overlay. */
object EnvironmentOverrides {
  def load(environment: Map[String, String]): Config = {
    val assignments = Vector.newBuilder[String]

    environment.get("PEKKO_REMOTE_HOST").filter(_.nonEmpty).foreach { value =>
      assignments += s"pekko.remote.artery.canonical.hostname = ${quote(value)}"
    }
    environment.get("PEKKO_REMOTE_PORT").flatMap(parsePort).foreach { value =>
      assignments += s"pekko.remote.artery.canonical.port = $value"
    }
    environment.get("PEKKO_CLUSTER_SEED_NODES").map(csv).filter(_.nonEmpty).foreach { nodes =>
      assignments += s"pekko.cluster.seed-nodes = [${nodes.map(quote).mkString(", ")}]"
    }
    environment.get("PEKKO_CLUSTER_ROLES").map(csv).filter(_.nonEmpty).foreach { roles =>
      assignments += s"pekko.cluster.roles = [${roles.map(quote).mkString(", ")}]"
    }
    environment.get("PEKKO_PERSISTENCE_JOURNAL_PLUGIN").filter(_.nonEmpty).foreach { value =>
      assignments += s"pekko.persistence.journal.plugin = ${quote(value)}"
    }
    environment.get("PEKKO_PERSISTENCE_SNAPSHOT_PLUGIN").filter(_.nonEmpty).foreach { value =>
      assignments += s"pekko.persistence.snapshot-store.plugin = ${quote(value)}"
    }
    environment.get("MULTIAGENT_LLM_MODEL").filter(_.nonEmpty).foreach { value =>
      assignments += s"multiagent.llm.model = ${quote(value)}"
    }

    ConfigFactory.parseString(assignments.result().mkString("\n"))
      .withFallback(ConfigFactory.load())
      .resolve()
  }

  private def csv(value: String): Vector[String] =
    value.split(',').iterator.map(_.trim).filter(_.nonEmpty).toVector

  private def parsePort(value: String): Option[Int] =
    Try(value.toInt).toOption.filter(port => port > 0 && port <= 65535)

  private def quote(value: String): String =
    '"' + value.replace("\\", "\\\\").replace("\"", "\\\"") + '"'
}
