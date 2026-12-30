package io.github.multiagent.platform.runtime

import io.github.multiagent.platform.domain.AgentCommand.{ExecuteTask, WorkflowResultAcknowledged}
import io.github.multiagent.platform.domain.CollaborationPattern.{ParallelSynthesis, ProposalReviewLoop, Sequential}
import io.github.multiagent.platform.domain.ReviewLoopCompletion.{MaxRoundsReached, RatingsAccepted}
import io.github.multiagent.platform.domain.WorkflowCommand._
import io.github.multiagent.platform.domain.WorkflowEvent._
import io.github.multiagent.platform.domain.WorkflowStatus._
import io.github.multiagent.platform.domain.WorkflowTaskOutcome._
import io.github.multiagent.platform.domain.WorkflowTaskPurpose._
import io.github.multiagent.platform.domain._

import org.apache.pekko.actor.typed.Behavior
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.cluster.sharding.typed.scaladsl.EntityTypeKey
import org.apache.pekko.persistence.typed.{PersistenceId, RecoveryCompleted}
import org.apache.pekko.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, RetentionCriteria}

/**
  * Deterministic, persistent coordinator for one problem. It owns workflow
  * topology and the approval gate; specialists only execute their assignments.
  */
object WorkflowEntity {
  val TypeKey: EntityTypeKey[WorkflowCommand] = EntityTypeKey[WorkflowCommand]("Workflow")

  def apply(
      workflowId: WorkflowId,
      agentDirectory: AgentDirectory,
      settings: WorkflowSettings
  ): Behavior[WorkflowCommand] =
    Behaviors.withTimers[WorkflowCommand] { timers =>
      Behaviors.setup { _ =>
        timers.startTimerWithFixedDelay(
          RetryPendingTasks,
          RetryPendingTasks,
          settings.taskRetryInterval
        )

        def agentIdFor(specialistId: SpecialistId): AgentId =
          WorkflowScopedIds.agentId(workflowId, specialistId)

        def makeTask(
            state: WorkflowState,
            specialistId: SpecialistId,
            round: Int = 1,
            purpose: WorkflowTaskPurpose = Contribution
        ): WorkflowTask = {
          val plan = state.agentSet.getOrElse(
            throw new IllegalStateException("cannot schedule a task before a workflow starts")
          )
          val problem = state.problem.getOrElse(
            throw new IllegalStateException("cannot schedule a task without a problem")
          )
          val specialist = plan.specialists.getOrElse(
            specialistId,
            throw new IllegalStateException(s"unknown specialist ${specialistId.value}")
          )
          val context = taskContext(state, plan, specialistId, round)
          val instruction = purposeInstruction(purpose)

          WorkflowTask(
            id = WorkflowScopedIds.taskId(workflowId, specialistId, round),
            workflowId = workflowId,
            turnId = WorkflowScopedIds.turnId(workflowId, specialistId, round),
            deliveryId = WorkflowScopedIds.deliveryId(workflowId, specialistId, round),
            agentId = agentIdFor(specialistId),
            specialist = specialist,
            prompt =
              s"""Solve the following problem as the ${specialistId.value} specialist.
                 |
                 |$problem
                 |
                 |$context
                 |
                 |$instruction
                 |""".stripMargin.trim,
            round = round,
            purpose = purpose
          )
        }

        def purposeInstruction(purpose: WorkflowTaskPurpose): String = purpose match {
          case Critique =>
            """Return a review using this exact, line-based envelope:
              |ACCEPTANCE_SCALE: <1|2|3>
              |JUSTIFICATION: <specific non-empty justification>
              |
              |You may add clearly labelled sections after JUSTIFICATION. 1 means not accepted,
              |2 means moderately accepted subject to the stated changes, and 3 means accepted.
              |Do not claim to approve or launch a product.""".stripMargin
          case RiskAssessment =>
            """Return a risk review using this exact, line-based envelope:
              |RISK_RATING: <1|2|3>
              |JUSTIFICATION: <specific non-empty risk justification>
              |
              |You may add clearly labelled sections after JUSTIFICATION. 1 means not accepted,
              |2 means moderate risk subject to controls, and 3 means accepted. Do not claim to
              |approve or launch a product.""".stripMargin
          case RevisedProposal =>
            """Revise the proposal using every reviewer justification shown above. Preserve a
              |clear response to each finding, distinguish legal facts from assumptions, and
              |do not state that a human has approved or launched the product.""".stripMargin
          case InitialProposal =>
            """Create a decision-ready proposal. Distinguish legal facts, assumptions, open
              |questions, and controlled next steps. Do not state that a human has approved or
              |launched the product.""".stripMargin
          case Contribution =>
            "Return a concrete contribution for the workflow. State assumptions and uncertainty."
        }

        def taskContext(
            state: WorkflowState,
            plan: AgentSetDefinition,
            specialistId: SpecialistId,
            round: Int
        ): String =
          plan.collaboration match {
            case ParallelSynthesis(workers, synthesizer) if specialistId == synthesizer =>
              renderContributions(state, workers, round = 1)
            case Sequential(stages) =>
              val priorStages = stages.takeWhile(_ != specialistId)
              renderContributions(state, priorStages, round = 1)
            case ProposalReviewLoop(creator, critics, riskReviewer, _, _)
                if specialistId == creator && round > 1 =>
              val priorProposal = successfulAnswer(state, creator, round - 1).getOrElse(
                "No prior proposal was recorded. State this uncertainty explicitly."
              )
              s"""Previous proposal (round ${round - 1}):
                 |$priorProposal
                 |
                 |Validated reviews from round ${round - 1}:
                 |${renderReviewFeedback(state, critics :+ riskReviewer, round - 1)}""".stripMargin
            case ProposalReviewLoop(creator, critics, riskReviewer, _, _)
                if critics.contains(specialistId) || specialistId == riskReviewer =>
              val proposal = successfulAnswer(state, creator, round).getOrElse(
                "The creator proposal is unavailable; explain why no score can be assigned."
              )
              s"""Proposal to review (round $round):
                 |$proposal
                 |
                 |Review only the proposal above. Your score and justification become durable
                 |evidence for the next creator revision and for human approval.""".stripMargin
            case _ =>
              "No prior specialist contribution is available."
          }

        def successfulAnswer(
            state: WorkflowState,
            specialistId: SpecialistId,
            round: Int
        ): Option[String] =
          state.resultFor(specialistId, round).collect {
            case WorkflowTaskResult(_, _, _, _, _, Succeeded(answer, _)) => answer
          }

        def renderContributions(
            state: WorkflowState,
            specialistIds: Vector[SpecialistId],
            round: Int
        ): String = {
          val contributions = specialistIds.flatMap { specialistId =>
            successfulAnswer(state, specialistId, round).map { answer =>
              s"[${specialistId.value}]\n$answer"
            }
          }
          if (contributions.isEmpty) "No prior specialist contribution is available."
          else contributions.mkString("Prior specialist contributions:\n", "\n\n", "")
        }

        def renderReviewFeedback(
            state: WorkflowState,
            reviewers: Vector[SpecialistId],
            round: Int
        ): String =
          reviewers.map { reviewer =>
            state.assessmentFor(reviewer, round) match {
              case Some(assessment) =>
                s"[${reviewer.value}] rating ${assessment.rating.value}\n${assessment.justification}"
              case None =>
                s"[${reviewer.value}] no validated assessment was recorded"
            }
          }.mkString("\n\n")

        def dispatch(task: WorkflowTask): Unit =
          agentDirectory.tell(task.agentId, ExecuteTask(task))

        def dispatchAll(tasks: Iterable[WorkflowTask]): Unit =
          tasks.foreach(dispatch)

        def acknowledge(result: WorkflowTaskResult): Unit =
          agentDirectory.tell(
            result.agentId,
            WorkflowResultAcknowledged(result.workflowId, result.taskId, result.deliveryId)
          )

        def taskEventsForStart(state: WorkflowState): Vector[WorkflowEvent] =
          state.agentSet.toVector.flatMap { plan =>
            plan.collaboration match {
              case ParallelSynthesis(workers, _) =>
                workers.map(role => TaskScheduled(makeTask(state, role)))
              case Sequential(stages) =>
                stages.headOption.toVector.map(role => TaskScheduled(makeTask(state, role)))
              case ProposalReviewLoop(creator, _, _, _, _) =>
                val roundStarted = ReviewRoundStarted(1)
                val afterRoundStarted = WorkflowState.evolve(state, roundStarted)
                Vector(
                  roundStarted,
                  TaskScheduled(makeTask(afterRoundStarted, creator, round = 1, InitialProposal))
                )
            }
          }

        def isSuccessful(state: WorkflowState, specialistId: SpecialistId, round: Int = 1): Boolean =
          state.resultFor(specialistId, round).exists(_.outcome.isInstanceOf[Succeeded])

        def failureEvent(state: WorkflowState): Option[WorkflowEvent] =
          state.results.valuesIterator.toVector.sortBy(_.taskId.value).collectFirst {
            case WorkflowTaskResult(_, _, _, _, specialistId, WorkflowTaskOutcome.Failed(reason, _)) =>
              WorkflowFailed(s"Specialist ${specialistId.value} failed: $reason")
          }

        def proposalEvent(
            state: WorkflowState,
            specialistId: SpecialistId,
            revision: Int
        ): Option[WorkflowEvent] =
          state.resultFor(specialistId, revision).collect {
            case WorkflowTaskResult(_, _, _, _, _, Succeeded(answer, model)) =>
              ProposalCreated(
                SolutionProposal(
                  id = WorkflowScopedIds.proposalId(workflowId, revision),
                  text = answer,
                  model = model,
                  createdAtEpochMillis = System.currentTimeMillis(),
                  revision = revision
                )
              )
          }

        def reviewLoopProgression(
            state: WorkflowState,
            loop: ProposalReviewLoop
        ): Vector[WorkflowEvent] = {
          val round = state.currentReviewRound
          val reviewers = loop.critics :+ loop.riskReviewer
          if (round <= 0 || !isSuccessful(state, loop.creator, round)) Vector.empty
          else {
            val unscheduledReviewers = reviewers.filter(state.taskFor(_, round).isEmpty)
            if (unscheduledReviewers.nonEmpty)
              unscheduledReviewers.map { reviewer =>
                val purpose = if (reviewer == loop.riskReviewer) RiskAssessment else Critique
                TaskScheduled(makeTask(state, reviewer, round, purpose))
              }
            else if (!reviewers.forall(isSuccessful(state, _, round))) Vector.empty
            else {
              val assessments = reviewers.flatMap(reviewer => state.assessmentFor(reviewer, round))
              if (assessments.size != reviewers.size) Vector.empty
              else if (assessments.forall(_.rating.value >= loop.minimumAcceptedRating.value))
                Vector(ReviewLoopCompleted(RatingsAccepted)) ++
                  proposalEvent(state, loop.creator, round).toVector
              else if (round < loop.maxReviewRounds) {
                val nextRound = round + 1
                val roundStarted = ReviewRoundStarted(nextRound)
                val afterRoundStarted = WorkflowState.evolve(state, roundStarted)
                Vector(
                  roundStarted,
                  TaskScheduled(makeTask(afterRoundStarted, loop.creator, nextRound, RevisedProposal))
                )
              } else
                Vector(ReviewLoopCompleted(MaxRoundsReached)) ++
                  proposalEvent(state, loop.creator, round).toVector
            }
          }
        }

        /** Pure workflow progression after a result and any review assessment have been folded. */
        def progressionEvents(state: WorkflowState): Vector[WorkflowEvent] =
          if (state.status != Collaborating || state.proposal.nonEmpty) Vector.empty
          else {
            val failure = failureEvent(state)
            failure.toVector ++ state.agentSet.toVector.flatMap { plan =>
              if (failure.nonEmpty) Vector.empty
              else
                plan.collaboration match {
                  case ParallelSynthesis(workers, synthesizer) =>
                    if (!workers.forall(isSuccessful(state, _))) Vector.empty
                    else {
                      state.taskFor(synthesizer) match {
                        case None => Vector(TaskScheduled(makeTask(state, synthesizer)))
                        case Some(_) => proposalEvent(state, synthesizer, revision = 1).toVector
                      }
                    }

                  case Sequential(stages) =>
                    val nextStage = stages.find(role => state.taskFor(role).isEmpty)
                    nextStage match {
                      case Some(role) =>
                        val priorStages = stages.takeWhile(_ != role)
                        if (priorStages.forall(isSuccessful(state, _)))
                          Vector(TaskScheduled(makeTask(state, role)))
                        else Vector.empty
                      case None =>
                        proposalEvent(state, stages.last, revision = 1).toVector
                    }

                  case loop: ProposalReviewLoop =>
                    reviewLoopProgression(state, loop)
                }
            }
          }

        def validatedAssessment(
            task: WorkflowTask,
            result: WorkflowTaskResult
        ): Either[String, Option[ReviewAssessment]] =
          result.outcome match {
            case Succeeded(answer, _) =>
              task.purpose match {
                case Critique => parseAssessment(answer, "ACCEPTANCE_SCALE").map(Some(_))
                case RiskAssessment => parseAssessment(answer, "RISK_RATING").map(Some(_))
                case _ => Right(None)
              }
            case _ => Right(None)
          }

        def parseAssessment(answer: String, ratingLabel: String): Either[String, ReviewAssessment] = {
          val scorePattern =
            ("(?m)^\\s*" + java.util.regex.Pattern.quote(ratingLabel) + "\\s*:\\s*([123])\\s*$").r
          val scores = scorePattern.findAllMatchIn(answer).map(_.group(1).toInt).toVector
          val justificationPattern =
            "(?ms)^\\s*JUSTIFICATION\\s*:\\s*(.+?)(?=^\\s*[A-Z][A-Z0-9_ -]*\\s*:|\\z)".r
          val justification = justificationPattern
            .findFirstMatchIn(answer)
            .map(_.group(1).trim)
            .filter(_.nonEmpty)

          if (scores.size != 1)
            Left(s"expected exactly one $ratingLabel line with a rating from 1 to 3")
          else
            ReviewRating.fromInt(scores.head) match {
              case None => Left(s"$ratingLabel must be a rating from 1 to 3")
              case Some(_) if justification.isEmpty =>
                Left("expected a non-empty JUSTIFICATION section")
              case Some(rating) => Right(ReviewAssessment(rating, justification.get))
            }
        }

        def toView(state: WorkflowState): WorkflowView =
          WorkflowView(
            workflowId = workflowId,
            agentSetId = state.agentSet.map(_.id),
            status = state.status,
            proposal = state.proposal,
            tasks = state.tasks.valuesIterator.toVector.sortBy(task => (task.round, task.id.value)).map { task =>
              WorkflowTaskView(
                taskId = task.id,
                specialistId = task.specialist.id,
                outcome = state.results.get(task.id).map(_.outcome),
                round = task.round,
                purpose = task.purpose,
                assessment = state.assessments.get(task.id)
              )
            },
            currentReviewRound = state.currentReviewRound,
            reviewLoopCompletion = state.reviewLoopCompletion,
            sourceBrief = state.problem,
            configuration = state.agentSet.map { plan =>
              plan.collaboration match {
                case ParallelSynthesis(_, _) =>
                  WorkflowConfigurationView(
                    agentSetRevision = plan.revision,
                    collaborationKind = "parallel-synthesis"
                  )
                case Sequential(_) =>
                  WorkflowConfigurationView(
                    agentSetRevision = plan.revision,
                    collaborationKind = "sequential"
                  )
                case ProposalReviewLoop(_, _, _, maxReviewRounds, minimumAcceptedRating) =>
                  WorkflowConfigurationView(
                    agentSetRevision = plan.revision,
                    collaborationKind = "proposal-review-loop",
                    maxReviewRounds = Some(maxReviewRounds),
                    minimumAcceptedRating = Some(minimumAcceptedRating)
                  )
              }
            }
          )

        val commandHandler: (WorkflowState, WorkflowCommand) => Effect[WorkflowEvent, WorkflowState] = {
          case (state, StartProblem(agentSetId, problem, replyTo)) if !state.isStarted =>
            if (problem.trim.isEmpty) Effect.reply(replyTo)(WorkflowStartReply.InvalidProblem("problem must not be empty"))
            else {
              settings.agentSets.get(agentSetId) match {
                case None => Effect.reply(replyTo)(WorkflowStartReply.UnknownAgentSet(agentSetId))
                case Some(plan) =>
                  val started = WorkflowStarted(problem.trim, plan, System.currentTimeMillis())
                  val afterStart = WorkflowState.evolve(state, started)
                  val taskEvents = taskEventsForStart(afterStart)
                  Effect
                    .persist(started +: taskEvents)
                    .thenRun((_: WorkflowState) =>
                      dispatchAll(taskEvents.collect { case TaskScheduled(task) => task })
                    )
                    .thenReply(replyTo)(_ => WorkflowStartReply.Accepted(workflowId, agentSetId))
              }
            }

          case (state, StartProblem(_, _, replyTo)) =>
            Effect.reply(replyTo)(WorkflowStartReply.AlreadyKnown(workflowId, state.status))

          case (state, GetWorkflow(replyTo)) =>
            Effect.reply(replyTo)(toView(state))

          case (state, ReceiveTaskResult(result)) =>
            state.tasks.get(result.taskId) match {
              case Some(task)
                  if result.workflowId == workflowId &&
                    task.agentId == result.agentId &&
                    task.deliveryId == result.deliveryId &&
                    task.specialist.id == result.specialistId =>
                if (state.results.contains(result.taskId)) {
                  // The result was already persisted; an acknowledgement may
                  // simply have been lost, so re-send it without another event.
                  acknowledge(result)
                  Effect.none
                } else if (state.status != Collaborating) {
                  // A terminal workflow no longer consumes new contributions,
                  // but the sending agent still needs its durable outbox ack.
                  acknowledge(result)
                  Effect.none
                } else {
                  val recorded = TaskResultRecorded(result)
                  validatedAssessment(task, result) match {
                    case Left(reason) =>
                      val failure = WorkflowFailed(
                        s"Invalid ${task.purpose} response from ${task.specialist.id.value}: $reason"
                      )
                      Effect
                        .persist(Vector(recorded, failure))
                        .thenRun((_: WorkflowState) => acknowledge(result))
                    case Right(assessment) =>
                      val assessmentEvents = assessment.toVector.map(value =>
                        ReviewAssessmentRecorded(task.id, value)
                      )
                      val afterRecorded = WorkflowState.evolve(state, recorded)
                      val afterAssessment = assessmentEvents.foldLeft(afterRecorded)(WorkflowState.evolve)
                      val followUps = progressionEvents(afterAssessment)
                      Effect
                        .persist(Vector(recorded) ++ assessmentEvents ++ followUps)
                        .thenRun((_: WorkflowState) => {
                          acknowledge(result)
                          dispatchAll(followUps.collect { case TaskScheduled(task) => task })
                        })
                  }
                }
              case _ => Effect.none
            }

          case (state, ApproveProposal(proposalId, approver, comment, replyTo)) =>
            state.proposal match {
              case Some(proposal) if proposal.id != proposalId =>
                Effect.reply(replyTo)(HumanApprovalReply.StaleProposal(proposal.id))
              case Some(proposal) if state.status == AwaitingHumanApproval =>
                Effect
                  .persist(ProposalApproved(proposal.id, approver, comment))
                  .thenReply(replyTo)(_ => HumanApprovalReply.Approved(proposal.id))
              case _ =>
                Effect.reply(replyTo)(HumanApprovalReply.NotAwaitingApproval(state.status))
            }

          case (state, RejectProposal(proposalId, reviewer, feedback, replyTo)) =>
            state.proposal match {
              case Some(proposal) if proposal.id != proposalId =>
                Effect.reply(replyTo)(HumanApprovalReply.StaleProposal(proposal.id))
              case Some(proposal) if state.status == AwaitingHumanApproval =>
                Effect
                  .persist(ProposalRejected(proposal.id, reviewer, feedback))
                  .thenReply(replyTo)(_ => HumanApprovalReply.Rejected(proposal.id))
              case _ =>
                Effect.reply(replyTo)(HumanApprovalReply.NotAwaitingApproval(state.status))
            }

          case (state, RetryPendingTasks) if state.status == Collaborating =>
            dispatchAll(state.pendingTasks)
            Effect.none

          case (_, RetryPendingTasks) => Effect.none

          case (_, Stop) => Effect.stop()
        }

        EventSourcedBehavior[WorkflowCommand, WorkflowEvent, WorkflowState](
          persistenceId = PersistenceId(WorkflowEntity.TypeKey.name, workflowId.value),
          emptyState = WorkflowState.empty,
          commandHandler = commandHandler,
          eventHandler = WorkflowState.evolve
        )
          .withRetention(
            RetentionCriteria.snapshotEvery(
              numberOfEvents = settings.snapshotEvery,
              keepNSnapshots = settings.keepSnapshots
            )
          )
          .receiveSignal {
            case (state, RecoveryCompleted) if state.status == Collaborating =>
              dispatchAll(state.pendingTasks)
            case _ => ()
          }
      }
    }
}
