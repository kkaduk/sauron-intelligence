package io.github.multiagent.platform.runtime

import io.github.multiagent.platform.domain.AgentCommand._
import io.github.multiagent.platform.domain.AgentEvent._
import io.github.multiagent.platform.domain._
import io.github.multiagent.platform.ports.{
  ExternalWorldRegistry,
  LlmGateway,
  LlmRequest,
  ScopedExternalWorld
}

import org.apache.pekko.actor.typed.Behavior
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.cluster.sharding.typed.scaladsl.EntityTypeKey
import org.apache.pekko.persistence.typed.{PersistenceId, RecoveryCompleted}
import org.apache.pekko.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, RetentionCriteria}

import scala.util.{Failure, Success}

/**
  * A single logical agent. Cluster Sharding may move it between nodes, while
  * Pekko Persistence reconstructs its memory from events and snapshots.
  */
object AgentEntity {
  val TypeKey: EntityTypeKey[AgentCommand] = EntityTypeKey[AgentCommand]("Agent")

  def apply(
      agentId: AgentId,
      llm: LlmGateway,
      directory: AgentDirectory,
      settings: AgentSettings,
      workflowDirectory: WorkflowDirectory = WorkflowDirectory.unavailable,
      externalWorlds: ExternalWorldRegistry = ExternalWorldRegistry.empty
  ): Behavior[AgentCommand] =
    Behaviors.withTimers[AgentCommand] { timers =>
      Behaviors.setup { context =>
        timers.startTimerWithFixedDelay(
          RetryPendingDeliveries,
          RetryPendingDeliveries,
          settings.deliveryRetryInterval
        )

      def systemPromptFor(
          turn: TurnRecord,
          externalWorld: Option[ScopedExternalWorld]
      ): String =
        turn.capability match {
          case Some(capability) =>
            val listedCapabilities = capability.capabilities.toVector.sorted.mkString(", ")
            val permittedTools = capability.externalWorld.toolPolicy.allowedTools.toVector.sorted.mkString(", ")
            val externalWorldInstructions = externalWorld match {
              case Some(_) if permittedTools.nonEmpty =>
                s"""A policy-bound external-world connection '${capability.externalWorld.connectionId.value}'
                   |is installed for this task. The only permitted tool names are: $permittedTools.
                   |Use only tool results returned by the runtime; never invent a tool result.""".stripMargin
              case Some(_) =>
                s"""This task is bound to '${capability.externalWorld.connectionId.value}', but its policy
                   |grants no external tools. Do not claim to have accessed external information.""".stripMargin
              case None =>
                "No external-world capability was resolved. Do not claim to have accessed external information."
            }
            s"""${capability.systemPrompt}
               |
               |You are the ${capability.id.value} specialist.
               |Declared capabilities: ${if (listedCapabilities.nonEmpty) listedCapabilities else "none"}.
               |$externalWorldInstructions
               |""".stripMargin.trim
          case None => settings.systemPrompt
        }

      def requestFor(
          state: AgentMemory,
          turn: TurnRecord,
          externalWorld: Option[ScopedExternalWorld]
      ): LlmRequest =
        LlmRequest(
          agentId = agentId,
          turnId = turn.id,
          model = turn.capability.fold(settings.model)(_.model),
          messages = state.conversation(systemPromptFor(turn, externalWorld)),
          externalWorld = externalWorld
        )

      def resolveExternalWorld(turn: TurnRecord): Either[LlmFailure, Option[ScopedExternalWorld]] =
        turn.capability match {
          case None => Right(None)
          case Some(capability) =>
            externalWorlds
              .bind(capability.externalWorld)
              .left
              .map(failure => LlmFailure(failure.reason, failure.retryable))
              .map(Some(_))
        }

      def invokeModel(state: AgentMemory, turn: TurnRecord): Unit = {
        resolveExternalWorld(turn) match {
          case Left(failure) =>
            // A recovered entity may land on a node where the required
            // connection is absent. Fail closed and turn it into the same
            // durable workflow outcome as an ordinary model failure.
            context.self ! ModelCompleted(turn.id, Left(failure))
          case Right(externalWorld) =>
            context.pipeToSelf(llm.complete(requestFor(state, turn, externalWorld))) {
              case Success(result) => ModelCompleted(turn.id, result)
              case Failure(error) =>
                ModelCompleted(
                  turn.id,
                  Left(LlmFailure(Option(error.getMessage).getOrElse(error.getClass.getSimpleName), retryable = true))
                )
            }
        }
      }

      def redrivePending(state: AgentMemory): Unit =
        state.pendingTurns.foreach(invokeModel(state, _))

      def sendDelivery(delivery: PendingDelivery): Unit =
        delivery match {
          case PendingDelivery.ToAgent(to, payload) =>
            payload match {
              case OutboundDelivery.Work(message) =>
                directory.tell(to, ReceiveWork(message))
              case OutboundDelivery.Answer(answer) =>
                directory.tell(to, ReceivePeerAnswer(answer))
            }
          case PendingDelivery.ToWorkflow(to, result) =>
            workflowDirectory.tell(to, WorkflowCommand.ReceiveTaskResult(result))
        }

      def redrivePendingDeliveries(state: AgentMemory): Unit =
        state.pendingOutboundDeliveries.foreach(sendDelivery)

      def peerAnswerFor(turn: TurnRecord, completion: LlmCompletion): Option[(AgentId, PeerAnswer)] =
        turn.origin match {
          case TurnOrigin.Peer(source, messageId, correlationId) =>
            Some((source, PeerAnswer(messageId, agentId, completion.text, correlationId)))
          case TurnOrigin.User => None
          case _: TurnOrigin.Workflow => None
        }

      def workflowResultFor(
          turn: TurnRecord,
          outcome: WorkflowTaskOutcome
      ): Option[WorkflowTaskResult] =
        turn.origin match {
          case TurnOrigin.Workflow(workflowId, taskId, deliveryId, specialistId) =>
            Some(
              WorkflowTaskResult(
                workflowId = workflowId,
                taskId = taskId,
                deliveryId = deliveryId,
                agentId = agentId,
                specialistId = specialistId,
                outcome = outcome
              )
            )
          case _ => None
        }

      def peerTurnId(message: AgentMessage): TurnId =
        TurnId(s"peer:${message.id.value}")

      val commandHandler: (AgentMemory, AgentCommand) => Effect[AgentEvent, AgentMemory] = {
        case (state, SubmitTurn(turnId, prompt, replyTo)) =>
          state.turn(turnId) match {
            case Some(existing) =>
              Effect.reply(replyTo)(TurnSubmission.AlreadyKnown(turnId, existing.status))
            case None =>
              val turn = TurnRecord(
                id = turnId,
                prompt = prompt,
                origin = TurnOrigin.User,
                submittedAtEpochMillis = System.currentTimeMillis(),
                status = TurnStatus.Pending
              )
              Effect
                .persist(TurnAccepted(turn))
                .thenRun(nextState => invokeModel(nextState, turn))
                .thenReply(replyTo)(_ => TurnSubmission.Accepted(turnId))
          }

        case (state, GetTurn(turnId, replyTo)) =>
          val record = state.turn(turnId)
          Effect.reply(replyTo)(TurnView(turnId, record.map(_.status), record.map(_.prompt)))

        case (state, GetMemory(replyTo)) =>
          Effect.reply(replyTo)(MemoryView(state.turnOrder.flatMap(state.turn), state.peerAnswers))

        case (state, Delegate(to, messageId, body, correlationId, replyTo)) =>
          if (state.delegatedMessageIds.contains(messageId)) {
            Effect.reply(replyTo)(DelegationSubmission.AlreadyKnown(messageId, to))
          } else {
            val message = AgentMessage(messageId, agentId, body, correlationId)
            Effect
              .persist(WorkDelegated(to, message))
              .thenRun((nextState: AgentMemory) =>
                nextState.pendingDelivery(messageId).foreach(sendDelivery)
              )
              .thenReply(replyTo)(_ => DelegationSubmission.Accepted(messageId, to))
          }

        case (state, ExecuteTask(task)) =>
          if (task.agentId != agentId || state.turn(task.turnId).nonEmpty) {
            // Task ids and turn ids are stable. A recovered workflow may
            // resend an assignment, which must never create a second LLM call.
            Effect.none
          } else {
            val turn = TurnRecord(
              id = task.turnId,
              prompt = task.prompt,
              origin = TurnOrigin.Workflow(
                workflowId = task.workflowId,
                taskId = task.id,
                deliveryId = task.deliveryId,
                specialistId = task.specialist.id
              ),
              submittedAtEpochMillis = System.currentTimeMillis(),
              status = TurnStatus.Pending,
              capability = Some(task.specialist)
            )
            resolveExternalWorld(turn) match {
              case Right(_) =>
                Effect
                  .persist(TurnAccepted(turn))
                  .thenRun(nextState => invokeModel(nextState, turn))
              case Left(failure) =>
                val result = workflowResultFor(
                  turn,
                  WorkflowTaskOutcome.Failed(failure.reason, failure.retryable)
                ).getOrElse(
                  throw new IllegalStateException("workflow task must produce a workflow result")
                )
                Effect
                  .persist(
                    Seq(
                      TurnAccepted(turn),
                      ModelInvocationFailed(turn.id, failure.reason, failure.retryable),
                      WorkflowResultQueued(result)
                    )
                  )
                  .thenRun((nextState: AgentMemory) =>
                    nextState.pendingDelivery(result.deliveryId).foreach(sendDelivery)
                  )
            }
          }

        case (state, ReceiveWork(message)) =>
          if (state.receivedMessageIds.contains(message.id)) {
            // The original durable receipt may have succeeded while its reply
            // was lost. Re-acknowledging a duplicate is therefore safe.
            directory.tell(message.from, DeliveryAcknowledged(message.id, agentId))
            Effect.none
          } else {
            val turn = TurnRecord(
              id = peerTurnId(message),
              prompt = message.body,
              origin = TurnOrigin.Peer(message.from, message.id, message.correlationId),
              submittedAtEpochMillis = System.currentTimeMillis(),
              status = TurnStatus.Pending
            )
            Effect
              .persist(Seq(WorkReceived(message), TurnAccepted(turn)))
              // Do not confirm business delivery until the receipt is in the
              // journal. Otherwise a crash between an early acknowledgement
              // and persistence could lose the delegated work permanently.
              .thenRun { nextState =>
                directory.tell(message.from, DeliveryAcknowledged(message.id, agentId))
                invokeModel(nextState, turn)
              }
          }

        case (state, DeliveryAcknowledged(messageId, by)) =>
          if (state.pendingDelivery(messageId).exists {
                case PendingDelivery.ToAgent(to, _) => to == by
                case _ => false
              })
            Effect.persist(DeliveryAcknowledgedRecorded(messageId, by))
          else Effect.none

        case (state, WorkflowResultAcknowledged(workflowId, taskId, deliveryId)) =>
          state.pendingDelivery(deliveryId) match {
            case Some(PendingDelivery.ToWorkflow(destination, result))
                if destination == workflowId && result.taskId == taskId =>
              Effect.persist(WorkflowResultDeliveryAcknowledged(deliveryId))
            case _ => Effect.none
          }

        case (state, ReceivePeerAnswer(answer)) =>
          val alreadyRecorded = state.peerAnswers.exists { existing =>
            existing.messageId == answer.messageId && existing.from == answer.from
          }
          if (alreadyRecorded) {
            directory.tell(answer.from, DeliveryAcknowledged(answer.messageId, agentId))
            Effect.none
          } else {
            Effect
              .persist(PeerAnswerRecorded(answer))
              .thenRun { (_: AgentMemory) =>
                directory.tell(answer.from, DeliveryAcknowledged(answer.messageId, agentId))
              }
          }

        case (state, ModelCompleted(turnId, Right(completion))) if state.isPending(turnId) =>
          state.turn(turnId) match {
            case Some(turn) =>
              workflowResultFor(turn, WorkflowTaskOutcome.Succeeded(completion.text, completion.model)) match {
                case Some(result) =>
                  Effect
                    .persist(
                      Seq(
                        ModelResponseRecorded(turnId, completion.text, completion.model),
                        WorkflowResultQueued(result)
                      )
                    )
                    .thenRun((nextState: AgentMemory) =>
                      nextState.pendingDelivery(result.deliveryId).foreach(sendDelivery)
                    )
                case None =>
                  peerAnswerFor(turn, completion) match {
                    case Some((recipient, answer)) =>
                      Effect
                        .persist(
                          Seq(
                            ModelResponseRecorded(turnId, completion.text, completion.model),
                            PeerAnswerQueued(recipient, answer)
                          )
                        )
                        .thenRun((nextState: AgentMemory) =>
                          nextState.pendingDelivery(answer.messageId).foreach(sendDelivery)
                        )
                    case None =>
                      Effect.persist(ModelResponseRecorded(turnId, completion.text, completion.model))
                  }
              }
            case None => Effect.none
          }

        case (state, ModelCompleted(turnId, Left(failure))) if state.isPending(turnId) =>
          state.turn(turnId) match {
            case Some(turn) =>
              workflowResultFor(turn, WorkflowTaskOutcome.Failed(failure.reason, failure.retryable)) match {
                case Some(result) =>
                  Effect
                    .persist(
                      Seq(
                        ModelInvocationFailed(turnId, failure.reason, failure.retryable),
                        WorkflowResultQueued(result)
                      )
                    )
                    .thenRun((nextState: AgentMemory) =>
                      nextState.pendingDelivery(result.deliveryId).foreach(sendDelivery)
                    )
                case None =>
                  Effect.persist(ModelInvocationFailed(turnId, failure.reason, failure.retryable))
              }
            case None => Effect.none
          }

        case (_, ModelCompleted(_, _)) =>
          // Completion can arrive after a retry, a recovery, or passivation.
          // The persisted turn status makes this safely idempotent.
          Effect.none

        case (state, RetryPendingDeliveries) =>
          redrivePendingDeliveries(state)
          Effect.none

        case (_, Stop) =>
          Effect.stop()
      }

      EventSourcedBehavior[AgentCommand, AgentEvent, AgentMemory](
        persistenceId = PersistenceId(AgentEntity.TypeKey.name, agentId.value),
        emptyState = AgentMemory.empty(settings.memoryTurnLimit),
        commandHandler = commandHandler,
        eventHandler = AgentMemory.evolve
      )
        .withRetention(
          RetentionCriteria.snapshotEvery(
            numberOfEvents = settings.snapshotEvery,
            keepNSnapshots = settings.keepSnapshots
          )
        )
        .receiveSignal {
          case (state, RecoveryCompleted) =>
            redrivePending(state)
            redrivePendingDeliveries(state)
        }
      }
    }
}
