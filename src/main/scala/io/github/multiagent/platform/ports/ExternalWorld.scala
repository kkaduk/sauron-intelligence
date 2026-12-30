package io.github.multiagent.platform.ports

import io.github.multiagent.platform.domain.{CborSerializable, ExternalWorldBinding, ExternalWorldConnectionId}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/**
  * Capability boundary for the agent's external world. An MCP implementation
  * belongs here, after it enforces an allow-list and explicit approval policy.
  */
final case class ToolDefinition(
    server: String,
    name: String,
    description: String,
    inputSchemaJson: String,
    sideEffecting: Boolean = false
) extends CborSerializable

final case class ToolPolicy(
    allowedServers: Set[String],
    allowedTools: Set[String],
    sideEffectsRequireApproval: Boolean
) extends CborSerializable

/** A requested tool invocation. Authorization is deliberately separate. */
final case class ToolCall(
    idempotencyKey: String,
    server: String,
    tool: String,
    argumentsJson: String
) extends CborSerializable {
  require(idempotencyKey.nonEmpty, "tool-call idempotency key must not be empty")
  require(server.nonEmpty, "tool-call server must not be empty")
  require(tool.nonEmpty, "tool-call name must not be empty")
}

/**
  * A future human/tool-approval adapter persists this grant before executing a
  * side-effecting call. It is intentionally distinct from final proposal
  * approval, which happens after the workflow has produced a solution.
  */
final case class ToolApproval(
    approvalId: String,
    approvedBy: String,
    toolCallIdempotencyKey: String
) extends CborSerializable {
  require(approvalId.nonEmpty, "tool approval id must not be empty")
  require(approvedBy.nonEmpty, "tool approver must not be empty")
  require(toolCallIdempotencyKey.nonEmpty, "approved tool-call key must not be empty")
}

final case class ToolResult(content: String, isError: Boolean) extends CborSerializable
final case class ToolFailure(reason: String, retryable: Boolean) extends CborSerializable

/**
  * A named, deployment-local external-world connection. Endpoints are runtime
  * configuration; credentials remain in the deployment secret store and are
  * never copied into agent or workflow events.
  */
final case class ExternalWorldConnection(
    id: ExternalWorldConnectionId,
    kind: String,
    endpoint: Option[String],
    description: String
) {
  require(kind.nonEmpty, "external-world connection kind must not be empty")
}

/**
  * Raw deployment adapter. Implementations may speak MCP, a command service,
  * or another external protocol, but they never receive a specialist's policy
  * directly. That policy is applied by [[ScopedExternalWorld]].
  */
trait ExternalWorld {
  def discover(): Future[Vector[ToolDefinition]]
  def execute(call: ToolCall): Future[Either[ToolFailure, ToolResult]]
}

/**
  * A policy-bound, node-local view of exactly one external-world connection.
  * It is deliberately runtime-only: actors persist an [[ExternalWorldBinding]]
  * and resolve this capability again after relocation or recovery.
  */
trait ScopedExternalWorld {
  def binding: ExternalWorldBinding
  def connection: ExternalWorldConnection

  /** Lists only tools permitted by the specialist's persisted policy. */
  def discover(): Future[Vector[ToolDefinition]]

  /**
    * Executes only a discovered, policy-allowed tool. Side-effecting tools
    * require a matching [[ToolApproval]] when the policy demands it.
    */
  def execute(
      call: ToolCall,
      approval: Option[ToolApproval] = None
  ): Future[Either[ToolFailure, ToolResult]]
}

/**
  * Node-local registry for named connections and their installed adapters.
  * A specialist persists only a connection id plus policy, never an endpoint,
  * credential, raw adapter, or live client.
  */
trait ExternalWorldRegistry {
  def connection(id: ExternalWorldConnectionId): Option[ExternalWorldConnection]
  def bind(binding: ExternalWorldBinding): Either[ToolFailure, ScopedExternalWorld]
}

object ExternalWorldRegistry {
  val empty: ExternalWorldRegistry = new ExternalWorldRegistry {
    override def connection(id: ExternalWorldConnectionId): Option[ExternalWorldConnection] = None

    override def bind(binding: ExternalWorldBinding): Either[ToolFailure, ScopedExternalWorld] =
      Left(
        ToolFailure(
          s"External-world connection '${binding.connectionId.value}' is not configured on this node",
          retryable = false
        )
      )
  }

  /**
    * Builds a registry from deployment configuration and adapters installed on
    * this node. `disabled` connections (and bindings with no permitted tools)
    * are intentionally bound to a no-tools adapter; a connection that grants
    * tools fails closed until its adapter is supplied.
    */
  def configured(
      connections: Map[ExternalWorldConnectionId, ExternalWorldConnection],
      adapters: Map[ExternalWorldConnectionId, ExternalWorld] = Map.empty,
      executionContext: ExecutionContext = ExecutionContext.global
  ): ExternalWorldRegistry =
    new ExternalWorldRegistry {
      override def connection(id: ExternalWorldConnectionId): Option[ExternalWorldConnection] =
        connections.get(id)

      override def bind(binding: ExternalWorldBinding): Either[ToolFailure, ScopedExternalWorld] =
        connections.get(binding.connectionId) match {
          case None =>
            Left(
              ToolFailure(
                s"External-world connection '${binding.connectionId.value}' is not configured on this node",
                retryable = false
              )
            )

          case Some(connection) =>
            adapters.get(connection.id)
              .orElse(
                Option.when(
                  connection.kind == "disabled" || binding.toolPolicy.allowedTools.isEmpty
                )(ExternalWorld.disabled)
              ) match {
              case Some(adapter) =>
                Right(new PolicyBoundExternalWorld(binding, connection, adapter)(executionContext))
              case None =>
                Left(
                  ToolFailure(
                    s"External-world adapter is not installed for '${connection.id.value}'",
                    retryable = false
                  )
                )
            }
        }
    }

  private final class PolicyBoundExternalWorld(
      override val binding: ExternalWorldBinding,
      override val connection: ExternalWorldConnection,
      adapter: ExternalWorld
  )(implicit executionContext: ExecutionContext)
      extends ScopedExternalWorld {

    private val policy = binding.toolPolicy

    override def discover(): Future[Vector[ToolDefinition]] =
      if (policy.allowedServers.isEmpty || policy.allowedTools.isEmpty) Future.successful(Vector.empty)
      else
        adapter
          .discover()
          .map(_.filter(isAllowed))
          .recover { case NonFatal(_) => Vector.empty }

    override def execute(
        call: ToolCall,
        approval: Option[ToolApproval]
    ): Future[Either[ToolFailure, ToolResult]] =
      rejectionFor(call) match {
        case Some(failure) => Future.successful(Left(failure))
        case None =>
          adapter
            .discover()
            .flatMap { definitions =>
              definitions.find(definition => definition.server == call.server && definition.name == call.tool) match {
                case None =>
                  Future.successful(
                    Left(
                      ToolFailure(
                        s"Tool '${call.server}/${call.tool}' is not exposed by connection '${connection.id.value}'",
                        retryable = false
                      )
                    )
                  )
                case Some(definition)
                    if definition.sideEffecting && policy.sideEffectsRequireApproval &&
                      !approval.exists(_.toolCallIdempotencyKey == call.idempotencyKey) =>
                  Future.successful(
                    Left(
                      ToolFailure(
                        s"Tool '${call.server}/${call.tool}' requires explicit approval",
                        retryable = false
                      )
                    )
                  )
                case Some(_) => adapter.execute(call)
              }
            }
            .recover { case NonFatal(error) =>
              Left(
                ToolFailure(
                  s"External-world operation failed: ${Option(error.getMessage).getOrElse(error.getClass.getSimpleName)}",
                  retryable = true
                )
              )
            }
      }

    private def isAllowed(definition: ToolDefinition): Boolean =
      policy.allowedServers.contains(definition.server) && policy.allowedTools.contains(definition.name)

    private def rejectionFor(call: ToolCall): Option[ToolFailure] =
      if (!policy.allowedServers.contains(call.server))
        Some(ToolFailure(s"Tool server '${call.server}' is not permitted", retryable = false))
      else if (!policy.allowedTools.contains(call.tool))
        Some(ToolFailure(s"Tool '${call.tool}' is not permitted", retryable = false))
      else None
  }
}

object ExternalWorld {
  /** Safe default until a deployment installs an MCP adapter. */
  val disabled: ExternalWorld = new ExternalWorld {
    override def discover(): Future[Vector[ToolDefinition]] =
      Future.successful(Vector.empty)

    override def execute(call: ToolCall): Future[Either[ToolFailure, ToolResult]] =
      Future.successful(Left(ToolFailure("No external-world adapter is installed", retryable = false)))
  }
}
