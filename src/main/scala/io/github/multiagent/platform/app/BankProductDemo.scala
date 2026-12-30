package io.github.multiagent.platform.app

import io.github.multiagent.platform.domain.HumanApprovalReply.{Approved, Rejected}
import io.github.multiagent.platform.domain.WorkflowStartReply
import io.github.multiagent.platform.domain.WorkflowStatus
import io.github.multiagent.platform.domain.WorkflowTaskOutcome.{Failed, Succeeded}
import io.github.multiagent.platform.domain._
import io.github.multiagent.platform.runtime.WorkflowClient

import org.apache.pekko.actor.typed.{ActorSystem, Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.util.Timeout

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.UUID
import scala.concurrent.{Await, Future}
import scala.concurrent.blocking
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}

/**
  * Local, interactive ingress for the bank-product demo. It is intentionally
  * a console rather than an authenticated production approval API.
  */
object BankProductDemo {
  private val DefaultAgentSet = AgentSetId("bank-product-legislation-demo")
  private val DefaultInputResource = "demo/bank-product-legislation.md"

  final case class Arguments(
      workflowId: WorkflowId,
      agentSetId: AgentSetId,
      inputPath: Option[Path]
  )

  def main(args: Array[String]): Unit =
    parseArguments(args.toVector) match {
      case Left(message) =>
        Console.err.println(message)
        Console.err.println(usage)
        sys.exit(2)
      case Right(arguments) =>
        readInput(arguments.inputPath) match {
          case Left(message) =>
            Console.err.println(message)
            sys.exit(2)
          case Right(problem) =>
            val config = EnvironmentOverrides.load(sys.env)
            val settings = PlatformSettings.load(config)
            if (!settings.workflow.agentSets.contains(arguments.agentSetId)) {
              Console.err.println(s"Configured agent set '${arguments.agentSetId.value}' was not found.")
              sys.exit(2)
            }
            val system = ActorSystem[Nothing](
              DemoGuardian(arguments, problem, settings),
              "multiagent",
              config
            )
            Await.result(system.whenTerminated, Duration.Inf)
        }
    }

  private def usage: String =
    "Usage: BankProductDemo start [--workflow-id <id>] [--agent-set <id>] [--input <path>]"

  private def parseArguments(args: Vector[String]): Either[String, Arguments] =
    args.headOption match {
      case Some("start") =>
        var remaining = args.tail
        var workflowId = s"bank-product-demo-${UUID.randomUUID()}"
        var agentSetId = DefaultAgentSet.value
        var inputPath: Option[Path] = None
        var error: Option[String] = None

        while (remaining.nonEmpty && error.isEmpty) {
          remaining.head match {
            case "--workflow-id" if remaining.size >= 2 && remaining(1).nonEmpty =>
              workflowId = remaining(1)
              remaining = remaining.drop(2)
            case "--agent-set" if remaining.size >= 2 && remaining(1).nonEmpty =>
              agentSetId = remaining(1)
              remaining = remaining.drop(2)
            case "--input" if remaining.size >= 2 && remaining(1).nonEmpty =>
              inputPath = Some(Paths.get(remaining(1)))
              remaining = remaining.drop(2)
            case option =>
              error = Some(s"Unknown or incomplete option '$option'.")
          }
        }

        error match {
          case Some(message) => Left(message)
          case None =>
            Try(Arguments(WorkflowId(workflowId), AgentSetId(agentSetId), inputPath)).toEither.left.map { error =>
              Option(error.getMessage).getOrElse("Invalid demo argument.")
            }
        }
      case _ => Left("Expected the 'start' command.")
    }

  private def readInput(path: Option[Path]): Either[String, String] =
    path match {
      case Some(value) =>
        Try(new String(Files.readAllBytes(value), StandardCharsets.UTF_8)).toEither.left.map { error =>
          s"Could not read demo input '$value': ${Option(error.getMessage).getOrElse(error.getClass.getSimpleName)}"
        }
      case None =>
        Option(getClass.getClassLoader.getResourceAsStream(DefaultInputResource)) match {
          case None => Left(s"Classpath resource '$DefaultInputResource' is missing.")
          case Some(stream) =>
            try Right(new String(stream.readAllBytes(), StandardCharsets.UTF_8))
            catch {
              case error: Exception =>
                Left(
                  s"Could not read classpath demo input: ${Option(error.getMessage).getOrElse(error.getClass.getSimpleName)}"
                )
            } finally stream.close()
        }
    }

  private object DemoGuardian {
    def apply(
        arguments: Arguments,
        problem: String,
        settings: PlatformSettings
    ): Behavior[Nothing] =
      Behaviors.setup[Nothing] { context =>
        PlatformBootstrap.start(context, settings)
        context.spawn(DemoConsole(arguments, problem), "bank-product-demo-console")
        Behaviors.empty
      }
  }

  private object DemoConsole {
    sealed trait Command
    private case object Poll extends Command
    private final case class Started(reply: WorkflowStartReply) extends Command
    private final case class StartFailed(reason: String) extends Command
    private final case class Viewed(view: WorkflowView) extends Command
    private final case class ViewFailed(reason: String) extends Command
    private final case class ConsoleInput(value: String) extends Command
    private final case class ApprovalRecorded(reply: HumanApprovalReply) extends Command
    private final case class ApprovalFailed(reason: String) extends Command

    private sealed trait HumanDecision
    private object HumanDecision {
      final case class Approve(comment: String) extends HumanDecision
      final case class Reject(feedback: String) extends HumanDecision
      case object Quit extends HumanDecision
    }

    def apply(arguments: Arguments, problem: String): Behavior[Command] =
      Behaviors.withTimers[Command] { timers =>
        Behaviors.setup[Command] { context =>
          implicit val timeout: Timeout = Timeout(10.seconds)
          implicit val executionContext = context.executionContext
          val workflowClient = WorkflowClient(context.system)

          def requestStart(): Unit =
            context.pipeToSelf(workflowClient.start(arguments.workflowId, arguments.agentSetId, problem)) {
              case Success(reply) => Started(reply)
              case Failure(error) => StartFailed(reasonFor(error))
            }

          def requestView(): Unit =
            context.pipeToSelf(workflowClient.view(arguments.workflowId)) {
              case Success(view) => Viewed(view)
              case Failure(error) => ViewFailed(reasonFor(error))
            }

          def requestInput(): Unit =
            context.pipeToSelf(Future(blocking(Option(scala.io.StdIn.readLine()).getOrElse("quit")))) {
              case Success(value) => ConsoleInput(value)
              case Failure(error) => ConsoleInput(s"quit # input error: ${reasonFor(error)}")
            }

          def requestApproval(proposalId: ProposalId, decision: HumanDecision): Unit = decision match {
            case HumanDecision.Approve(comment) =>
              context.pipeToSelf(
                workflowClient.approve(
                  arguments.workflowId,
                  proposalId,
                  approver = "demo-product-governance",
                  comment = comment
                )
              ) {
                case Success(reply) => ApprovalRecorded(reply)
                case Failure(error) => ApprovalFailed(reasonFor(error))
              }
            case HumanDecision.Reject(feedback) =>
              context.pipeToSelf(
                workflowClient.reject(
                  arguments.workflowId,
                  proposalId,
                  reviewer = "demo-product-governance",
                  feedback = feedback
                )
              ) {
                case Success(reply) => ApprovalRecorded(reply)
                case Failure(error) => ApprovalFailed(reasonFor(error))
              }
            case HumanDecision.Quit =>
              Console.out.println("Leaving the workflow in its persisted current state.")
              context.system.terminate()
          }

          def schedulePoll(): Unit =
            timers.startSingleTimer(Poll, Poll, 500.millis)

          def awaitHuman(proposalId: ProposalId): Behavior[Command] =
            Behaviors.receiveMessage {
              case ConsoleInput(value) =>
                parseDecision(value) match {
                  case Left(message) =>
                    Console.out.println(message)
                    Console.out.println("Enter `approve <comment>`, `reject <feedback>`, or `quit`.")
                    requestInput()
                    Behaviors.same
                  case Right(HumanDecision.Quit) =>
                    requestApproval(proposalId, HumanDecision.Quit)
                    Behaviors.stopped
                  case Right(decision) =>
                    requestApproval(proposalId, decision)
                    waitingForApproval(proposalId)
                }
              case _ => Behaviors.same
            }

          def waitingForApproval(proposalId: ProposalId): Behavior[Command] =
            Behaviors.receiveMessage {
              case ApprovalRecorded(Approved(id)) =>
                Console.out.println(s"Human approval recorded for proposal ${id.value}.")
                schedulePoll()
                active
              case ApprovalRecorded(Rejected(id)) =>
                Console.out.println(s"Human rejection recorded for proposal ${id.value}.")
                schedulePoll()
                active
              case ApprovalRecorded(other) =>
                Console.out.println(s"Approval command was not accepted: $other")
                schedulePoll()
                active
              case ApprovalFailed(reason) =>
                Console.out.println(s"Could not record the human decision: $reason")
                requestInput()
                awaitHuman(proposalId)
              case _ => Behaviors.same
            }

          def active: Behavior[Command] =
            Behaviors.receiveMessage { command =>
              command match {
                case Started(WorkflowStartReply.Accepted(workflowId, agentSetId)) =>
                  Console.out.println(
                    s"Started workflow ${workflowId.value} with agent set ${agentSetId.value}. Waiting for review evidence..."
                  )
                  schedulePoll()
                  Behaviors.same
                case Started(WorkflowStartReply.AlreadyKnown(workflowId, status)) =>
                  Console.out.println(s"Workflow ${workflowId.value} already exists with status $status. Rendering it.")
                  schedulePoll()
                  Behaviors.same
                case Started(other) =>
                  Console.err.println(s"Could not start demo workflow: $other")
                  context.system.terminate()
                  Behaviors.stopped
                case StartFailed(reason) =>
                  Console.err.println(s"Could not start demo workflow: $reason")
                  context.system.terminate()
                  Behaviors.stopped
                case Poll =>
                  requestView()
                  Behaviors.same
                case Viewed(view) =>
                  view.status match {
                    case WorkflowStatus.Collaborating | WorkflowStatus.New =>
                      schedulePoll()
                      Behaviors.same
                    case WorkflowStatus.AwaitingHumanApproval =>
                      render(view)
                      view.proposal match {
                        case Some(proposal) =>
                          Console.out.println("Enter `approve <comment>`, `reject <feedback>`, or `quit`.")
                          requestInput()
                          awaitHuman(proposal.id)
                        case None =>
                          Console.err.println("Workflow awaits approval but did not return a proposal.")
                          context.system.terminate()
                          Behaviors.stopped
                      }
                    case WorkflowStatus.Approved(_, _) | WorkflowStatus.Rejected(_, _) =>
                      render(view)
                      context.system.terminate()
                      Behaviors.stopped
                    case WorkflowStatus.Failed(reason) =>
                      render(view)
                      Console.err.println(s"Demo workflow failed: $reason")
                      context.system.terminate()
                      Behaviors.stopped
                  }
                case ViewFailed(reason) =>
                  Console.err.println(s"Could not inspect demo workflow: $reason")
                  schedulePoll()
                  Behaviors.same
                case _ => Behaviors.same
              }
            }

          requestStart()
          active
        }
      }

    private def parseDecision(value: String): Either[String, HumanDecision] = {
      val trimmed = value.trim
      val parts = trimmed.split("\\s+", 2).toVector
      parts.headOption.map(_.toLowerCase) match {
        case Some("approve") =>
          Right(HumanDecision.Approve(parts.drop(1).headOption.filter(_.nonEmpty).getOrElse("Approved in local demo.")))
        case Some("reject") =>
          Right(HumanDecision.Reject(parts.drop(1).headOption.filter(_.nonEmpty).getOrElse("Rejected in local demo.")))
        case Some("quit") => Right(HumanDecision.Quit)
        case _ => Left("Unrecognized decision.")
      }
    }

    private def render(view: WorkflowView): Unit = {
      Console.out.println()
      Console.out.println(s"=== Bank-product workflow ${view.workflowId.value} ===")
      Console.out.println(s"Status: ${view.status}")
      Console.out.println(s"Review round reached: ${view.currentReviewRound}")
      Console.out.println(s"Review-loop completion: ${view.reviewLoopCompletion.getOrElse("not complete")}")
      Console.out.println("\nReview evidence:")
      view.tasks.sortBy(task => (task.round, task.specialistId.value)).foreach { task =>
        val outcome = task.outcome match {
          case Some(Succeeded(_, model)) => s"completed by $model"
          case Some(Failed(reason, _)) => s"failed: $reason"
          case None => "pending"
        }
        Console.out.println(
          s"- round ${task.round}, ${task.specialistId.value}, ${task.purpose}: $outcome"
        )
        task.assessment.foreach { assessment =>
          Console.out.println(s"  rating ${assessment.rating.value}: ${assessment.justification}")
        }
        task.outcome.collect { case Succeeded(answer, _) if task.assessment.nonEmpty => answer }.foreach { answer =>
          Console.out.println(s"  raw review:\n${indent(answer)}")
        }
      }
      view.proposal.foreach { proposal =>
        Console.out.println(s"\nProposal revision ${proposal.revision} (${proposal.id.value}):")
        Console.out.println(proposal.text)
      }
      Console.out.println("=== End workflow report ===\n")
    }

    private def indent(value: String): String =
      value.linesIterator.map(line => s"  $line").mkString("\n")

    private def reasonFor(error: Throwable): String =
      Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
  }
}
