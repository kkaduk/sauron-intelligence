package io.github.multiagent.platform.ports

import io.github.multiagent.platform.domain.{ExternalWorldBinding, ExternalWorldConnectionId}

import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{ExecutionContext, Future}

final class ExternalWorldSpec extends AnyWordSpec with Matchers with ScalaFutures {
  implicit val executionContext: ExecutionContext = ExecutionContext.global

  private val connectionId = ExternalWorldConnectionId("research")
  private val connection = ExternalWorldConnection(
    id = connectionId,
    kind = "mcp-streamable-http",
    endpoint = Some("https://example.invalid/mcp"),
    description = "Research connection"
  )

  "ExternalWorldRegistry" should {
    "fail closed when a configured connection has no installed adapter" in {
      val binding = ExternalWorldBinding(
        connectionId,
        ToolPolicy(Set("research"), Set("search"), sideEffectsRequireApproval = true)
      )
      val registry = ExternalWorldRegistry.configured(Map(connectionId -> connection))

      registry.bind(binding) match {
        case Left(failure) =>
          failure.reason should include("adapter")
          failure.reason should include(connectionId.value)
          failure.retryable shouldBe false
        case Right(_) => fail("a connection without an adapter must not be usable")
      }
    }

    "enforce a specialist's policy before invoking its dedicated adapter" in {
      val executionCount = new AtomicInteger(0)
      val adapter = new ExternalWorld {
        override def discover(): Future[Vector[ToolDefinition]] =
          Future.successful(
            Vector(
              ToolDefinition("research", "search", "read-only search", "{}"),
              ToolDefinition("research", "publish", "side-effecting publish", "{}", sideEffecting = true),
              ToolDefinition("other", "search", "other server", "{}")
            )
          )

        override def execute(call: ToolCall): Future[Either[ToolFailure, ToolResult]] = {
          executionCount.incrementAndGet()
          Future.successful(Right(ToolResult(s"executed ${call.tool}", isError = false)))
        }
      }
      val binding = ExternalWorldBinding(
        connectionId,
        ToolPolicy(
          allowedServers = Set("research"),
          allowedTools = Set("search", "publish"),
          sideEffectsRequireApproval = true
        )
      )
      val registry = ExternalWorldRegistry.configured(
        Map(connectionId -> connection),
        Map(connectionId -> adapter)
      )
      val scoped = registry.bind(binding) match {
        case Right(value) => value
        case Left(failure) => fail(s"expected a resolved connection, got $failure")
      }

      scoped.connection shouldBe connection
      scoped.binding shouldBe binding
      scoped.discover().futureValue.map(tool => tool.server -> tool.name) shouldBe
        Vector("research" -> "search", "research" -> "publish")

      scoped.execute(ToolCall("wrong-server", "other", "search", "{}")).futureValue match {
        case Left(failure) => failure.reason should include("not permitted")
        case Right(value) => fail(s"unexpected tool execution: $value")
      }
      scoped.execute(ToolCall("wrong-tool", "research", "delete", "{}")).futureValue match {
        case Left(failure) => failure.reason should include("not permitted")
        case Right(value) => fail(s"unexpected tool execution: $value")
      }
      scoped.execute(ToolCall("publish-1", "research", "publish", "{}")).futureValue match {
        case Left(failure) => failure.reason should include("approval")
        case Right(value) => fail(s"unexpected side-effecting tool execution: $value")
      }
      executionCount.get() shouldBe 0

      scoped.execute(
        ToolCall("publish-1", "research", "publish", "{}"),
        Some(ToolApproval("approval-1", "human-reviewer", "publish-1"))
      ).futureValue shouldBe Right(ToolResult("executed publish", isError = false))
      executionCount.get() shouldBe 1
    }
  }
}
