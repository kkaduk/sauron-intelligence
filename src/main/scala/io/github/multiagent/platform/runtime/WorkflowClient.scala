package io.github.multiagent.platform.runtime

import io.github.multiagent.platform.domain.WorkflowCommand._
import io.github.multiagent.platform.domain._

import org.apache.pekko.actor.typed.ActorSystem
import org.apache.pekko.cluster.sharding.typed.scaladsl.ClusterSharding
import org.apache.pekko.util.Timeout

import scala.concurrent.Future

/**
  * Typed ingress facade for starting workflows and recording human decisions.
  * An HTTP/gRPC/UI adapter must authenticate the human before supplying the
  * approver/reviewer value; a typed cluster message is not authentication.
  */
final class WorkflowClient private (
    sharding: ClusterSharding
)(implicit timeout: Timeout) {

  def start(
      workflowId: WorkflowId,
      agentSetId: AgentSetId,
      problem: String
  ): Future[WorkflowStartReply] =
    ref(workflowId).ask(replyTo => StartProblem(agentSetId, problem, replyTo))

  def view(workflowId: WorkflowId): Future[WorkflowView] =
    ref(workflowId).ask(replyTo => GetWorkflow(replyTo))

  def approve(
      workflowId: WorkflowId,
      proposalId: ProposalId,
      approver: String,
      comment: String
  ): Future[HumanApprovalReply] =
    ref(workflowId).ask(replyTo => ApproveProposal(proposalId, approver, comment, replyTo))

  def reject(
      workflowId: WorkflowId,
      proposalId: ProposalId,
      reviewer: String,
      feedback: String
  ): Future[HumanApprovalReply] =
    ref(workflowId).ask(replyTo => RejectProposal(proposalId, reviewer, feedback, replyTo))

  private def ref(workflowId: WorkflowId) =
    sharding.entityRefFor(WorkflowEntity.TypeKey, workflowId.value)
}

object WorkflowClient {
  def apply(system: ActorSystem[_])(implicit timeout: Timeout): WorkflowClient =
    new WorkflowClient(ClusterSharding(system))
}
