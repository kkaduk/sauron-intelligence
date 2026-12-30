package io.github.multiagent.platform.runtime

import io.github.multiagent.platform.domain.AgentCommand
import io.github.multiagent.platform.domain.AgentCommand.ExecuteTask
import io.github.multiagent.platform.domain.CollaborationPattern.{ParallelSynthesis, ProposalReviewLoop, Sequential}
import io.github.multiagent.platform.domain.ReviewLoopCompletion.{MaxRoundsReached, RatingsAccepted}
import io.github.multiagent.platform.domain.ReviewRating
import io.github.multiagent.platform.domain.WorkflowCommand._
import io.github.multiagent.platform.domain.WorkflowStatus
import io.github.multiagent.platform.domain.WorkflowTaskOutcome.Succeeded
import io.github.multiagent.platform.domain._
import io.github.multiagent.platform.ports.ToolPolicy

import org.apache.pekko.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.wordspec.AnyWordSpecLike

import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

final class WorkflowEntitySpec
    extends ScalaTestWithActorTestKit
    with AnyWordSpecLike
    with Matchers
    with Eventually {

  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(3, Seconds), interval = Span(25, Millis))

  private val researchConnection = ExternalWorldConnectionId("research")

  private def capability(id: String): SpecialistCapability =
    SpecialistCapability(
      id = SpecialistId(id),
      systemPrompt = s"You are the $id specialist.",
      model = "test-model",
      externalWorld = ExternalWorldBinding(
        researchConnection,
        ToolPolicy(Set("research"), Set("search"), sideEffectsRequireApproval = true)
      ),
      capabilities = Set(id)
    )

  private def settings(plan: AgentSetDefinition): WorkflowSettings =
    WorkflowSettings(
      agentSets = Map(plan.id -> plan),
      snapshotEvery = 10,
      keepSnapshots = 1,
      taskRetryInterval = 1.second,
      entityRole = None
    )

  private def result(task: WorkflowTask, text: String): WorkflowTaskResult =
    WorkflowTaskResult(
      workflowId = task.workflowId,
      taskId = task.id,
      deliveryId = task.deliveryId,
      agentId = task.agentId,
      specialistId = task.specialist.id,
      outcome = Succeeded(text, "test-model")
    )

  private def taskMessages(
      messages: ConcurrentLinkedQueue[(AgentId, AgentCommand)]
  ): Vector[WorkflowTask] =
    messages.iterator().asScala.collect { case (_, ExecuteTask(task)) => task }.toVector

  "WorkflowEntity" must {
    "derive injective workflow-scoped specialist ids when source ids contain colons" in {
      val firstSpecialist = SpecialistId("c")
      val secondSpecialist = SpecialistId("b:specialist:c")
      val firstPlan = AgentSetDefinition(
        id = AgentSetId("first-team"),
        revision = "1",
        specialists = Map(firstSpecialist -> capability(firstSpecialist.value)),
        collaboration = Sequential(Vector(firstSpecialist)),
        approval = HumanApprovalPolicy()
      )
      val secondPlan = AgentSetDefinition(
        id = AgentSetId("second-team"),
        revision = "1",
        specialists = Map(secondSpecialist -> capability(secondSpecialist.value)),
        collaboration = Sequential(Vector(secondSpecialist)),
        approval = HumanApprovalPolicy()
      )
      val messages = new ConcurrentLinkedQueue[(AgentId, AgentCommand)]()
      val directory = new AgentDirectory {
        override def tell(agentId: AgentId, command: AgentCommand): Unit =
          messages.add(agentId -> command)
      }
      // These values collide under delimiter concatenation:
      // workflow:a:specialist:b:specialist:c
      val firstWorkflowId = WorkflowId("a:specialist:b")
      val secondWorkflowId = WorkflowId("a")
      val first = spawn(WorkflowEntity(firstWorkflowId, directory, settings(firstPlan)))
      val second = spawn(WorkflowEntity(secondWorkflowId, directory, settings(secondPlan)))
      val starts = createTestProbe[WorkflowStartReply]()

      first ! StartProblem(firstPlan.id, "First problem", starts.ref)
      starts.expectMessage(WorkflowStartReply.Accepted(firstWorkflowId, firstPlan.id))
      second ! StartProblem(secondPlan.id, "Second problem", starts.ref)
      starts.expectMessage(WorkflowStartReply.Accepted(secondWorkflowId, secondPlan.id))

      eventually {
        val tasks = taskMessages(messages)
        val firstTask = tasks.find(_.workflowId == firstWorkflowId).getOrElse(fail("first task missing"))
        val secondTask = tasks.find(_.workflowId == secondWorkflowId).getOrElse(fail("second task missing"))

        firstTask.agentId should not equal secondTask.agentId
        firstTask.id should not equal secondTask.id
        firstTask.turnId should not equal secondTask.turnId
        firstTask.deliveryId should not equal secondTask.deliveryId
      }
    }

    "fan out specialist work, synthesize a proposal, and wait for human approval" in {
      val plan = AgentSetDefinition(
        id = AgentSetId("parallel-team"),
        revision = "1",
        specialists = Vector("researcher", "critic", "synthesizer")
          .map(id => SpecialistId(id) -> capability(id))
          .toMap,
        collaboration = ParallelSynthesis(
          workers = Vector(SpecialistId("researcher"), SpecialistId("critic")),
          synthesizer = SpecialistId("synthesizer")
        ),
        approval = HumanApprovalPolicy()
      )
      val messages = new ConcurrentLinkedQueue[(AgentId, AgentCommand)]()
      val directory = new AgentDirectory {
        override def tell(agentId: AgentId, command: AgentCommand): Unit =
          messages.add(agentId -> command)
      }
      val workflowId = WorkflowId("parallel-problem")
      val workflow = spawn(WorkflowEntity(workflowId, directory, settings(plan)))
      val start = createTestProbe[WorkflowStartReply]()
      val view = createTestProbe[WorkflowView]()
      val approval = createTestProbe[HumanApprovalReply]()

      workflow ! StartProblem(plan.id, "Design a resilient service", start.ref)
      start.expectMessage(WorkflowStartReply.Accepted(workflowId, plan.id))

      val workerTasks = eventually {
        val tasks = taskMessages(messages).filter(task => task.specialist.id != SpecialistId("synthesizer"))
        tasks.map(_.specialist.id).toSet shouldBe Set(SpecialistId("researcher"), SpecialistId("critic"))
        tasks
      }
      workerTasks.foreach { task =>
        workflow ! ReceiveTaskResult(result(task, s"${task.specialist.id.value} contribution"))
      }

      val synthesisTask = eventually {
        taskMessages(messages).find(_.specialist.id == SpecialistId("synthesizer")) should not be empty
        taskMessages(messages).find(_.specialist.id == SpecialistId("synthesizer")).get
      }
      workflow ! ReceiveTaskResult(result(synthesisTask, "Decision-ready solution"))

      val awaitingApproval = eventually {
        workflow ! GetWorkflow(view.ref)
        val current = view.receiveMessage()
        current.status shouldBe WorkflowStatus.AwaitingHumanApproval
        current.proposal.map(_.text) shouldBe Some("Decision-ready solution")
        current.sourceBrief shouldBe Some("Design a resilient service")
        current.configuration shouldBe Some(
          WorkflowConfigurationView(
            agentSetRevision = "1",
            collaborationKind = "parallel-synthesis"
          )
        )
        current
      }

      workflow ! ApproveProposal(
        awaitingApproval.proposal.get.id,
        approver = "human-reviewer",
        comment = "Approved for implementation",
        replyTo = approval.ref
      )
      approval.expectMessage(HumanApprovalReply.Approved(awaitingApproval.proposal.get.id))

      workflow ! GetWorkflow(view.ref)
      view.receiveMessage().status shouldBe
        WorkflowStatus.Approved("human-reviewer", "Approved for implementation")
    }

    "advance a sequential pattern only after the prior specialist result arrives" in {
      val plan = AgentSetDefinition(
        id = AgentSetId("sequential-team"),
        revision = "1",
        specialists = Vector("analyst", "designer")
          .map(id => SpecialistId(id) -> capability(id))
          .toMap,
        collaboration = Sequential(Vector(SpecialistId("analyst"), SpecialistId("designer"))),
        approval = HumanApprovalPolicy()
      )
      val messages = new ConcurrentLinkedQueue[(AgentId, AgentCommand)]()
      val directory = new AgentDirectory {
        override def tell(agentId: AgentId, command: AgentCommand): Unit =
          messages.add(agentId -> command)
      }
      val workflowId = WorkflowId("sequential-problem")
      val workflow = spawn(WorkflowEntity(workflowId, directory, settings(plan)))
      val start = createTestProbe[WorkflowStartReply]()
      val view = createTestProbe[WorkflowView]()
      val rejection = createTestProbe[HumanApprovalReply]()

      workflow ! StartProblem(plan.id, "Plan a rollout", start.ref)
      start.expectMessage(WorkflowStartReply.Accepted(workflowId, plan.id))

      val analyst = eventually {
        val tasks = taskMessages(messages)
        tasks.map(_.specialist.id) shouldBe Vector(SpecialistId("analyst"))
        tasks.head
      }
      workflow ! ReceiveTaskResult(result(analyst, "Analysis"))

      val designer = eventually {
        taskMessages(messages).find(_.specialist.id == SpecialistId("designer")) should not be empty
        taskMessages(messages).find(_.specialist.id == SpecialistId("designer")).get
      }
      designer.prompt should include("[analyst]")
      workflow ! ReceiveTaskResult(result(designer, "Final rollout plan"))

      val awaitingApproval = eventually {
        workflow ! GetWorkflow(view.ref)
        val current = view.receiveMessage()
        current.status shouldBe WorkflowStatus.AwaitingHumanApproval
        current.proposal.map(_.text) shouldBe Some("Final rollout plan")
        current
      }

      workflow ! RejectProposal(
        awaitingApproval.proposal.get.id,
        reviewer = "human-reviewer",
        feedback = "Needs a migration rollback plan",
        replyTo = rejection.ref
      )
      rejection.expectMessage(HumanApprovalReply.Rejected(awaitingApproval.proposal.get.id))

      workflow ! GetWorkflow(view.ref)
      view.receiveMessage().status shouldBe
        WorkflowStatus.Rejected("human-reviewer", "Needs a migration rollback plan")
    }

    "revise a proposal after non-passing reviews and expose accepted review evidence to a human" in {
      val creator = SpecialistId("idea-creator")
      val regulatoryCritic = SpecialistId("idea-critic-regulatory")
      val commercialCritic = SpecialistId("idea-critic-commercial")
      val riskAgent = SpecialistId("risk-agent")
      val plan = AgentSetDefinition(
        id = AgentSetId("bank-product-review-team"),
        revision = "1",
        specialists = Vector(creator, regulatoryCritic, commercialCritic, riskAgent)
          .map(id => id -> capability(id.value))
          .toMap,
        collaboration = ProposalReviewLoop(
          creator = creator,
          critics = Vector(regulatoryCritic, commercialCritic),
          riskReviewer = riskAgent,
          maxReviewRounds = 5,
          minimumAcceptedRating = ReviewRating.Moderate
        ),
        approval = HumanApprovalPolicy()
      )
      val messages = new ConcurrentLinkedQueue[(AgentId, AgentCommand)]()
      val directory = new AgentDirectory {
        override def tell(agentId: AgentId, command: AgentCommand): Unit =
          messages.add(agentId -> command)
      }
      val workflowId = WorkflowId("bank-product-review-problem")
      val workflow = spawn(WorkflowEntity(workflowId, directory, settings(plan)))
      val start = createTestProbe[WorkflowStartReply]()
      val view = createTestProbe[WorkflowView]()

      workflow ! StartProblem(plan.id, "Create an SME bank product", start.ref)
      start.expectMessage(WorkflowStartReply.Accepted(workflowId, plan.id))

      val firstCreatorTask = eventually {
        taskMessages(messages).find(task => task.specialist.id == creator && task.round == 1)
          .getOrElse(fail("first creator task missing"))
      }
      firstCreatorTask.purpose shouldBe WorkflowTaskPurpose.InitialProposal
      workflow ! ReceiveTaskResult(result(firstCreatorTask, "Draft one: charge for instant transfer access."))

      val firstReviews = eventually {
        val reviews = taskMessages(messages)
          .filter(task => task.round == 1 && task.specialist.id != creator)
          .groupBy(_.id)
          .values
          .map(_.head)
          .toVector
        reviews.map(_.specialist.id).toSet shouldBe Set(regulatoryCritic, commercialCritic, riskAgent)
        reviews
      }
      firstReviews.foreach {
        case task if task.specialist.id == regulatoryCritic =>
          workflow ! ReceiveTaskResult(
            result(task, "ACCEPTANCE_SCALE: 1\nJUSTIFICATION: The optional fee improperly bundles a regulated baseline.")
          )
        case task if task.specialist.id == commercialCritic =>
          workflow ! ReceiveTaskResult(
            result(task, "ACCEPTANCE_SCALE: 2\nJUSTIFICATION: The SME value needs measurable reconciliation outcomes.")
          )
        case task if task.specialist.id == riskAgent =>
          workflow ! ReceiveTaskResult(
            result(task, "RISK_RATING: 2\nJUSTIFICATION: A pricing control owner is required before human review.")
          )
        case task => fail(s"unexpected reviewer ${task.specialist.id.value}")
      }

      val secondCreatorTask = eventually {
        taskMessages(messages).find(task => task.specialist.id == creator && task.round == 2)
          .getOrElse(fail("second creator task missing"))
      }
      secondCreatorTask.purpose shouldBe WorkflowTaskPurpose.RevisedProposal
      secondCreatorTask.agentId shouldBe firstCreatorTask.agentId
      secondCreatorTask.id should not be firstCreatorTask.id
      secondCreatorTask.prompt should include("optional fee improperly bundles")
      secondCreatorTask.prompt should include("rating 1")
      workflow ! ReceiveTaskResult(result(secondCreatorTask, "Draft two: optional reconciliation workflow only."))

      val secondReviews = eventually {
        val reviews = taskMessages(messages)
          .filter(task => task.round == 2 && task.specialist.id != creator)
          .groupBy(_.id)
          .values
          .map(_.head)
          .toVector
        reviews.map(_.specialist.id).toSet shouldBe Set(regulatoryCritic, commercialCritic, riskAgent)
        reviews
      }
      secondReviews.foreach {
        case task if task.specialist.id == riskAgent =>
          workflow ! ReceiveTaskResult(
            result(task, "RISK_RATING: 3\nJUSTIFICATION: Named control owners make the scoped demo acceptable.")
          )
        case task =>
          workflow ! ReceiveTaskResult(
            result(task, "ACCEPTANCE_SCALE: 2\nJUSTIFICATION: Conditional acceptance with visible human review.")
          )
      }

      eventually {
        workflow ! GetWorkflow(view.ref)
        val current = view.receiveMessage()
        current.status shouldBe WorkflowStatus.AwaitingHumanApproval
        current.proposal.map(_.text) shouldBe Some("Draft two: optional reconciliation workflow only.")
        current.proposal.map(_.revision) shouldBe Some(2)
        current.reviewLoopCompletion shouldBe Some(RatingsAccepted)
        current.sourceBrief shouldBe Some("Create an SME bank product")
        current.configuration shouldBe Some(
          WorkflowConfigurationView(
            agentSetRevision = "1",
            collaborationKind = "proposal-review-loop",
            maxReviewRounds = Some(5),
            minimumAcceptedRating = Some(ReviewRating.Moderate)
          )
        )
        current.tasks.count(_.assessment.nonEmpty) shouldBe 6
      }
    }

    "stop a non-passing proposal review loop at its configured round cap" in {
      val creator = SpecialistId("creator")
      val criticOne = SpecialistId("critic-one")
      val criticTwo = SpecialistId("critic-two")
      val riskAgent = SpecialistId("risk")
      val plan = AgentSetDefinition(
        id = AgentSetId("capped-review-team"),
        revision = "1",
        specialists = Vector(creator, criticOne, criticTwo, riskAgent)
          .map(id => id -> capability(id.value))
          .toMap,
        collaboration = ProposalReviewLoop(
          creator = creator,
          critics = Vector(criticOne, criticTwo),
          riskReviewer = riskAgent,
          maxReviewRounds = 2,
          minimumAcceptedRating = ReviewRating.Moderate
        ),
        approval = HumanApprovalPolicy()
      )
      val messages = new ConcurrentLinkedQueue[(AgentId, AgentCommand)]()
      val directory = new AgentDirectory {
        override def tell(agentId: AgentId, command: AgentCommand): Unit =
          messages.add(agentId -> command)
      }
      val workflowId = WorkflowId("capped-review-problem")
      val workflow = spawn(WorkflowEntity(workflowId, directory, settings(plan)))
      val start = createTestProbe[WorkflowStartReply]()
      val view = createTestProbe[WorkflowView]()

      workflow ! StartProblem(plan.id, "Create a controlled product", start.ref)
      start.expectMessage(WorkflowStartReply.Accepted(workflowId, plan.id))

      (1 to 2).foreach { round =>
        val creatorTask = eventually {
          taskMessages(messages).find(task => task.specialist.id == creator && task.round == round)
            .getOrElse(fail(s"creator task missing for round $round"))
        }
        workflow ! ReceiveTaskResult(result(creatorTask, s"Draft $round with unresolved issue"))

        val reviews = eventually {
          val roundReviews = taskMessages(messages)
            .filter(task => task.round == round && task.specialist.id != creator)
            .groupBy(_.id)
            .values
            .map(_.head)
            .toVector
          roundReviews.map(_.specialist.id).toSet shouldBe Set(criticOne, criticTwo, riskAgent)
          roundReviews
        }
        reviews.foreach { task =>
          val review =
            if (task.specialist.id == riskAgent)
              "RISK_RATING: 1\nJUSTIFICATION: Material control remains unresolved."
            else
              "ACCEPTANCE_SCALE: 1\nJUSTIFICATION: Material product issue remains unresolved."
          workflow ! ReceiveTaskResult(result(task, review))
        }
      }

      eventually {
        workflow ! GetWorkflow(view.ref)
        val current = view.receiveMessage()
        current.status shouldBe WorkflowStatus.AwaitingHumanApproval
        current.proposal.map(_.text) shouldBe Some("Draft 2 with unresolved issue")
        current.proposal.map(_.revision) shouldBe Some(2)
        current.reviewLoopCompletion shouldBe Some(MaxRoundsReached)
        current.tasks.exists(_.round == 3) shouldBe false
      }
    }
  }
}
