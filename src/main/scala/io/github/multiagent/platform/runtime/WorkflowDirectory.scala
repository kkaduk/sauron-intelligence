package io.github.multiagent.platform.runtime

import io.github.multiagent.platform.domain.{WorkflowCommand, WorkflowId}

/** Stable typed route to a workflow entity, independent of its current node. */
trait WorkflowDirectory {
  def tell(workflowId: WorkflowId, command: WorkflowCommand): Unit
}

object WorkflowDirectory {
  /** Safe test/default implementation for agents that are not workflow workers. */
  val unavailable: WorkflowDirectory = new WorkflowDirectory {
    override def tell(workflowId: WorkflowId, command: WorkflowCommand): Unit = ()
  }
}
