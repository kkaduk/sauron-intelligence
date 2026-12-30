package io.github.multiagent.platform.runtime

import io.github.multiagent.platform.domain.AgentCommand._
import io.github.multiagent.platform.domain._
import io.github.multiagent.platform.ports.{
  ExternalWorld,
  ExternalWorldConnection,
  ExternalWorldRegistry,
  LlmGateway,
  LlmRequest,
  ToolPolicy
}

import org.apache.pekko.actor.typed.ActorRef
import org.apache.pekko.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration._
import scala.collection.concurrent.TrieMap
import scala.jdk.CollectionConverters._
import java.util.concurrent.ConcurrentLinkedQueue

final class AgentEntitySpec
    extends ScalaTestWithActorTestKit
    with AnyWordSpecLike
    with Matchers
    with Eventually {

  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(3, Seconds), interval = Span(25, Millis))

  "AgentEntity" must {
    "persist an accepted turn and complete it through a typed LLM callback" in {
      val result = Promise[Either[LlmFailure, LlmCompletion]]()
      val gateway = new LlmGateway {
        override def complete(request: LlmRequest): Future[Either[LlmFailure, LlmCompletion]] =
          result.future
      }
      val noOpDirectory = new AgentDirectory {
        override def tell(agentId: AgentId, command: AgentCommand): Unit = ()
      }
      val settings = AgentSettings(
        model = "test-model",
        systemPrompt = "system",
        memoryTurnLimit = 4,
        snapshotEvery = 10,
        keepSnapshots = 1,
        deliveryRetryInterval = 1.second,
        entityRole = None
      )
      val agent = spawn(AgentEntity(AgentId("test-agent"), gateway, noOpDirectory, settings))
      val submission = createTestProbe[TurnSubmission]()
      val view = createTestProbe[TurnView]()
      val turnId = TurnId("turn-1")

      agent ! SubmitTurn(turnId, "Explain event sourcing", submission.ref)
      submission.expectMessage(TurnSubmission.Accepted(turnId))

      agent ! GetTurn(turnId, view.ref)
      view.expectMessage(TurnView(turnId, Some(TurnStatus.Pending), Some("Explain event sourcing")))

      result.success(Right(LlmCompletion("Persist immutable events.", "test-model")))

      eventually {
        agent ! GetTurn(turnId, view.ref)
        view.receiveMessage().status shouldBe
          Some(TurnStatus.Completed("Persist immutable events.", "test-model"))
      }
    }

    "deliver delegated work and its typed peer answer through agent directories" in {
      val routes = TrieMap.empty[AgentId, ActorRef[AgentCommand]]
      val directory = new AgentDirectory {
        override def tell(agentId: AgentId, command: AgentCommand): Unit =
          routes.get(agentId).foreach(_ ! command)
      }
      val settings = AgentSettings(
        model = "test-model",
        systemPrompt = "system",
        memoryTurnLimit = 4,
        snapshotEvery = 10,
        keepSnapshots = 1,
        deliveryRetryInterval = 1.second,
        entityRole = None
      )
      val sourceId = AgentId("source-agent")
      val workerId = AgentId("worker-agent")
      val source = spawn(AgentEntity(sourceId, LlmGateway.unavailable("not used"), directory, settings))
      val workerGateway = new LlmGateway {
        override def complete(request: LlmRequest): Future[Either[LlmFailure, LlmCompletion]] =
          Future.successful(Right(LlmCompletion("Delegated answer", "test-model")))
      }
      val worker = spawn(AgentEntity(workerId, workerGateway, directory, settings))
      routes.put(sourceId, source)
      routes.put(workerId, worker)

      val messageId = MessageId("delegation-1")
      val correlationId = CorrelationId("correlation-1")
      val delegated = createTestProbe[DelegationSubmission]()
      val memory = createTestProbe[MemoryView]()

      source ! Delegate(workerId, messageId, "Review this design", correlationId, delegated.ref)
      delegated.expectMessage(DelegationSubmission.Accepted(messageId, workerId))

      eventually {
        source ! GetMemory(memory.ref)
        memory.receiveMessage().peerAnswers should contain(
          PeerAnswer(messageId, workerId, "Delegated answer", correlationId)
        )
      }
    }

    "execute a specialized workflow task with its dedicated capability and return a durable result" in {
      val settings = AgentSettings(
        model = "fallback-model",
        systemPrompt = "fallback system prompt",
        memoryTurnLimit = 4,
        snapshotEvery = 10,
        keepSnapshots = 1,
        deliveryRetryInterval = 1.second,
        entityRole = None
      )
      val connectionId = ExternalWorldConnectionId("research")
      val capability = SpecialistCapability(
        id = SpecialistId("researcher"),
        systemPrompt = "Use only verified research evidence.",
        model = "specialist-model",
        externalWorld = ExternalWorldBinding(
          connectionId,
          ToolPolicy(Set("research"), Set("search"), sideEffectsRequireApproval = true)
        ),
        capabilities = Set("research")
      )
      val requests = new ConcurrentLinkedQueue[LlmRequest]()
      val gateway = new LlmGateway {
        override def complete(request: LlmRequest): Future[Either[LlmFailure, LlmCompletion]] = {
          requests.add(request)
          Future.successful(Right(LlmCompletion("Evidence-based contribution", "specialist-model")))
        }
      }
      val workflowMessages = new ConcurrentLinkedQueue[(WorkflowId, WorkflowCommand)]()
      val workflowDirectory = new WorkflowDirectory {
        override def tell(workflowId: WorkflowId, command: WorkflowCommand): Unit =
          workflowMessages.add(workflowId -> command)
      }
      val noOpDirectory = new AgentDirectory {
        override def tell(agentId: AgentId, command: AgentCommand): Unit = ()
      }
      val workflowId = WorkflowId("workflow-specialist")
      val agentId = AgentId("workflow:workflow-specialist:specialist:researcher")
      val task = WorkflowTask(
        id = WorkflowTaskId("workflow-specialist:researcher"),
        workflowId = workflowId,
        turnId = TurnId("workflow-task:workflow-specialist:researcher"),
        deliveryId = MessageId("workflow-result:workflow-specialist:researcher"),
        agentId = agentId,
        specialist = capability,
        prompt = "Research the platform requirements."
      )
      val worlds = ExternalWorldRegistry.configured(
        Map(
          connectionId -> ExternalWorldConnection(
            connectionId,
            kind = "mcp-streamable-http",
            endpoint = Some("https://example.invalid/mcp"),
            description = "test research connection"
          )
        ),
        adapters = Map(connectionId -> ExternalWorld.disabled)
      )
      val agent = spawn(
        AgentEntity(agentId, gateway, noOpDirectory, settings, workflowDirectory, worlds)
      )

      agent ! ExecuteTask(task)

      eventually {
        val request = requests.iterator().asScala.toVector.head
        request.model shouldBe "specialist-model"
        request.externalWorld.map(_.binding) shouldBe Some(capability.externalWorld)
        request.externalWorld.map(_.connection.id) shouldBe Some(connectionId)
        request.messages.head.content should include("Use only verified research evidence.")

        val result = workflowMessages.iterator().asScala.collectFirst {
          case (_, WorkflowCommand.ReceiveTaskResult(taskResult)) => taskResult
        }
        result.map(_.outcome) shouldBe
          Some(WorkflowTaskOutcome.Succeeded("Evidence-based contribution", "specialist-model"))
      }
    }

    "fail closed when a specialized task's dedicated external-world connection is unavailable" in {
      val settings = AgentSettings(
        model = "fallback-model",
        systemPrompt = "fallback system prompt",
        memoryTurnLimit = 4,
        snapshotEvery = 10,
        keepSnapshots = 1,
        deliveryRetryInterval = 1.second,
        entityRole = None
      )
      val missingConnection = ExternalWorldConnectionId("missing-research-world")
      val capability = SpecialistCapability(
        id = SpecialistId("researcher"),
        systemPrompt = "Use only verified research evidence.",
        model = "specialist-model",
        externalWorld = ExternalWorldBinding(
          missingConnection,
          ToolPolicy(Set("research"), Set("search"), sideEffectsRequireApproval = true)
        ),
        capabilities = Set("research")
      )
      val requests = new ConcurrentLinkedQueue[LlmRequest]()
      val gateway = new LlmGateway {
        override def complete(request: LlmRequest): Future[Either[LlmFailure, LlmCompletion]] = {
          requests.add(request)
          Future.successful(Right(LlmCompletion("must not be returned", "specialist-model")))
        }
      }
      val workflowMessages = new ConcurrentLinkedQueue[(WorkflowId, WorkflowCommand)]()
      val workflowDirectory = new WorkflowDirectory {
        override def tell(workflowId: WorkflowId, command: WorkflowCommand): Unit =
          workflowMessages.add(workflowId -> command)
      }
      val noOpDirectory = new AgentDirectory {
        override def tell(agentId: AgentId, command: AgentCommand): Unit = ()
      }
      val workflowId = WorkflowId("workflow-with-missing-world")
      val agentId = AgentId("specialist-with-missing-world")
      val task = WorkflowTask(
        id = WorkflowTaskId("task-with-missing-world"),
        workflowId = workflowId,
        turnId = TurnId("turn-with-missing-world"),
        deliveryId = MessageId("result-with-missing-world"),
        agentId = agentId,
        specialist = capability,
        prompt = "Research the platform requirements."
      )
      val agent = spawn(
        AgentEntity(
          agentId,
          gateway,
          noOpDirectory,
          settings,
          workflowDirectory,
          ExternalWorldRegistry.empty
        )
      )

      agent ! ExecuteTask(task)

      eventually {
        val result = workflowMessages.iterator().asScala.collectFirst {
          case (_, WorkflowCommand.ReceiveTaskResult(taskResult)) => taskResult
        }
        result match {
          case Some(WorkflowTaskResult(_, _, _, _, _, WorkflowTaskOutcome.Failed(reason, retryable))) =>
            reason should include(missingConnection.value)
            retryable shouldBe false
          case other => fail(s"expected a failed workflow result, got $other")
        }
        requests.iterator().asScala.toVector shouldBe empty
      }
    }
  }
}
