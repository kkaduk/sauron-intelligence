package io.github.multiagent.platform.app

import io.github.multiagent.platform.domain.HumanApprovalReply
import io.github.multiagent.platform.domain.WorkflowStatus
import io.github.multiagent.platform.domain._

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.{HttpURLConnection, URL, URLEncoder}
import java.nio.charset.StandardCharsets
import scala.concurrent.Future

private object LocalReviewerUiServerSpec {
  final case class Response(status: Int, body: String, location: Option[String])
}

final class LocalReviewerUiServerSpec extends AnyFunSuite with Matchers {
  import LocalReviewerUiServerSpec.Response

  private val workflowId = WorkflowId("reviewer-server-workflow")
  private val proposalId = ProposalId("reviewer-server-proposal")
  private val workflowView = WorkflowView(
    workflowId = workflowId,
    agentSetId = Some(AgentSetId("bank-product-legislation-demo")),
    status = WorkflowStatus.AwaitingHumanApproval,
    proposal = Some(SolutionProposal(proposalId, "Demo proposal", "test-model", 1L)),
    tasks = Vector.empty,
    sourceBrief = Some("Demo source evidence"),
    configuration = Some(
      WorkflowConfigurationView(
        agentSetRevision = "demo-revision",
        collaborationKind = "proposal-review-loop",
        maxReviewRounds = Some(5),
        minimumAcceptedRating = Some(ReviewRating.Moderate)
      )
    )
  )

  test("serves the local dashboard and records an unauthenticated demo approval through the typed gateway") {
    var approvals = Vector.empty[(WorkflowId, ProposalId, String)]
    val gateway = new ReviewerWorkflowGateway {
      override def view(id: WorkflowId): Future[WorkflowView] = {
        id shouldBe workflowId
        Future.successful(workflowView)
      }

      override def approve(
          id: WorkflowId,
          proposal: ProposalId,
          comment: String
      ): Future[HumanApprovalReply] = {
        approvals :+= ((id, proposal, comment))
        Future.successful(HumanApprovalReply.Approved(proposal))
      }

      override def reject(
          id: WorkflowId,
          proposal: ProposalId,
          feedback: String
      ): Future[HumanApprovalReply] =
        Future.successful(HumanApprovalReply.Rejected(proposal))
    }
    val server = LocalReviewerUiServer.start("127.0.0.1", 0, workflowId, gateway)

    try {
      val dashboard = request(new URL(server.url), "GET")
      dashboard.status shouldBe 200
      dashboard.body should include("Demo proposal")
      dashboard.body should include("demo-revision")

      val approval = request(
        new URL(server.url + "approve"),
        "POST",
        Some(s"proposalId=${encoded(proposalId.value)}&comment=${encoded("Approved from browser")}")
      )
      approval.status shouldBe 303
      approval.location shouldBe Some("/")
      approvals shouldBe Vector((workflowId, proposalId, "Approved from browser"))
    } finally server.stop()
  }

  test("returns a conflict when the workflow rejects a stale browser decision") {
    val gateway = new ReviewerWorkflowGateway {
      override def view(id: WorkflowId): Future[WorkflowView] = Future.successful(workflowView)

      override def approve(
          id: WorkflowId,
          proposal: ProposalId,
          comment: String
      ): Future[HumanApprovalReply] =
        Future.successful(HumanApprovalReply.StaleProposal(ProposalId("newer-proposal")))

      override def reject(
          id: WorkflowId,
          proposal: ProposalId,
          feedback: String
      ): Future[HumanApprovalReply] =
        Future.successful(HumanApprovalReply.Rejected(proposal))
    }
    val server = LocalReviewerUiServer.start("127.0.0.1", 0, workflowId, gateway)

    try {
      val response = request(
        new URL(server.url + "approve"),
        "POST",
        Some(s"proposalId=${encoded(proposalId.value)}")
      )
      response.status shouldBe 409
      response.body should include("newer-proposal")
    } finally server.stop()
  }

  private def request(url: URL, method: String, body: Option[String] = None): Response = {
    val connection = url.openConnection().asInstanceOf[HttpURLConnection]
    connection.setRequestMethod(method)
    connection.setInstanceFollowRedirects(false)
    body.foreach { value =>
      connection.setDoOutput(true)
      connection.setRequestProperty("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
      val output = connection.getOutputStream
      try output.write(value.getBytes(StandardCharsets.UTF_8))
      finally output.close()
    }
    val status = connection.getResponseCode
    val stream = if (status >= 400) connection.getErrorStream else connection.getInputStream
    val responseBody = if (stream == null) "" else {
      try new String(stream.readAllBytes(), StandardCharsets.UTF_8)
      finally stream.close()
    }
    Response(status, responseBody, Option(connection.getHeaderField("Location")))
  }

  private def encoded(value: String): String =
    URLEncoder.encode(value, StandardCharsets.UTF_8)
}
