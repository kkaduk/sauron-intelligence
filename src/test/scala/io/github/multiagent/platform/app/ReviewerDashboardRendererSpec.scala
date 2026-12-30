package io.github.multiagent.platform.app

import io.github.multiagent.platform.domain.ReviewLoopCompletion.MaxRoundsReached
import io.github.multiagent.platform.domain.ReviewRating
import io.github.multiagent.platform.domain.WorkflowStatus
import io.github.multiagent.platform.domain.WorkflowTaskOutcome.Succeeded
import io.github.multiagent.platform.domain.WorkflowTaskPurpose.{Critique, InitialProposal, RiskAssessment}
import io.github.multiagent.platform.domain._

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class ReviewerDashboardRendererSpec extends AnyFunSuite with Matchers {
  private val workflowId = WorkflowId("reviewer-ui-workflow")
  private val proposal = SolutionProposal(
    ProposalId("proposal-2"),
    "Proposal <script>must be escaped</script>",
    "review-model",
    1L,
    revision = 2
  )

  private def task(
      id: String,
      specialist: String,
      round: Int,
      purpose: WorkflowTaskPurpose,
      answer: String,
      assessment: Option[ReviewAssessment] = None
  ): WorkflowTaskView =
    WorkflowTaskView(
      taskId = WorkflowTaskId(id),
      specialistId = SpecialistId(specialist),
      outcome = Some(Succeeded(answer, "review-model")),
      round = round,
      purpose = purpose,
      assessment = assessment
    )

  private val completedView = WorkflowView(
    workflowId = workflowId,
    agentSetId = Some(AgentSetId("bank-product-legislation-demo")),
    status = WorkflowStatus.AwaitingHumanApproval,
    proposal = Some(proposal),
    tasks = Vector(
      task("creator-1", "idea-creator", 1, InitialProposal, "Initial proposal"),
      task(
        "risk-1",
        "risk-agent",
        1,
        RiskAssessment,
        "RISK_RATING: 1\nJUSTIFICATION: Historical issue",
        Some(ReviewAssessment(ReviewRating.NotAccepted, "Historical issue"))
      ),
      task(
        "critic-2",
        "idea-critic-regulatory",
        2,
        Critique,
        "ACCEPTANCE_SCALE: 2\nJUSTIFICATION: Conditional <img src=x>",
        Some(ReviewAssessment(ReviewRating.Moderate, "Conditional <img src=x>"))
      ),
      task(
        "risk-2",
        "risk-agent",
        2,
        RiskAssessment,
        "RISK_RATING: 2\nJUSTIFICATION: Control owner is still required",
        Some(ReviewAssessment(ReviewRating.Moderate, "Control owner is still required"))
      )
    ),
    currentReviewRound = 2,
    reviewLoopCompletion = Some(MaxRoundsReached),
    sourceBrief = Some("Legislation source <script>do not execute</script> & risk fixture"),
    configuration = Some(
      WorkflowConfigurationView(
        agentSetRevision = "2026-09-30.1",
        collaborationKind = "proposal-review-loop",
        maxReviewRounds = Some(5),
        minimumAcceptedRating = Some(ReviewRating.Moderate)
      )
    )
  )

  test("renders durable source, configuration, ratings, raw review evidence, and attention items") {
    val html = ReviewerDashboardRenderer.dashboard(completedView)

    html should include("bank-product-legislation-demo")
    html should include("2026-09-30.1")
    html should include("Review cap reached")
    html should include("Proposal ID")
    html should include("proposal-2")
    html should include("Revision</dt><dd>2")
    html should include("RISK_RATING: 2")
    html should include("ACCEPTANCE_SCALE: 2")
    html should include("Control owner is still required")
    html should include("Conditional — human attention required")
    html should include("action=\"/approve\"")
    html should include("action=\"/reject\"")
  }

  test("escapes untrusted workflow and model text") {
    val html = ReviewerDashboardRenderer.dashboard(completedView)

    html should include("&lt;script&gt;must be escaped&lt;/script&gt;")
    html should include("&lt;script&gt;do not execute&lt;/script&gt;")
    html should include("&lt;img src=x&gt;")
    html should not include "<script>must be escaped</script>"
    html should not include "<script>do not execute</script>"
    html should not include "<img src=x>"
  }

  test("hides decision controls outside the awaiting-human-approval state") {
    val html = ReviewerDashboardRenderer.dashboard(
      completedView.copy(status = WorkflowStatus.Approved("demo-reviewer-ui", "done"))
    )

    html should not include "action=\"/approve\""
    html should not include "action=\"/reject\""
    html should include("Approved by demo-reviewer-ui: done")
  }
}
