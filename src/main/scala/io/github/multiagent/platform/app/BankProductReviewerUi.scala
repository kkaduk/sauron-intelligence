package io.github.multiagent.platform.app

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import io.github.multiagent.platform.domain.HumanApprovalReply.{
  Approved,
  NotAwaitingApproval,
  Rejected,
  StaleProposal
}
import io.github.multiagent.platform.domain.WorkflowStatus
import io.github.multiagent.platform.domain.WorkflowTaskOutcome.{Failed, Succeeded}
import io.github.multiagent.platform.domain.WorkflowTaskPurpose.{Critique, RiskAssessment}
import io.github.multiagent.platform.domain._
import io.github.multiagent.platform.runtime.WorkflowClient

import org.apache.pekko.Done
import org.apache.pekko.actor.CoordinatedShutdown
import org.apache.pekko.actor.typed.{ActorSystem, Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.util.Timeout

import java.net.{InetAddress, InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.util.UUID
import java.util.concurrent.{ExecutorService, Executors}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/**
  * A loopback-only, unauthenticated browser reviewer for the bank-product demo.
  * It deliberately records a fixed demo identity and must not be deployed as a
  * production approval surface.
  */
object BankProductReviewerUi {
  private val DefaultAgentSet = AgentSetId("bank-product-legislation-demo")
  private val DefaultInputResource = "demo/bank-product-legislation.md"
  private val DefaultHost = "127.0.0.1"
  private val DefaultPort = 8080

  final case class Arguments(
      workflowId: WorkflowId,
      agentSetId: AgentSetId,
      inputPath: Option[Path],
      host: String,
      port: Int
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
              ReviewGuardian(arguments, problem, settings),
              "multiagent",
              config
            )
            Await.result(system.whenTerminated, Duration.Inf)
        }
    }

  private def usage: String =
    "Usage: BankProductReviewerUi start [--workflow-id <id>] [--agent-set <id>] [--input <path>] [--host <loopback-host>] [--port <port>]"

  private def parseArguments(args: Vector[String]): Either[String, Arguments] =
    args.headOption match {
      case Some("start") =>
        var remaining = args.tail
        var workflowId = s"bank-product-reviewer-${UUID.randomUUID()}"
        var agentSetId = DefaultAgentSet.value
        var inputPath: Option[Path] = None
        var host = DefaultHost
        var port = DefaultPort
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
            case "--host" if remaining.size >= 2 && remaining(1).nonEmpty =>
              host = remaining(1)
              remaining = remaining.drop(2)
            case "--port" if remaining.size >= 2 =>
              parsePort(remaining(1)) match {
                case Some(value) =>
                  port = value
                  remaining = remaining.drop(2)
                case None => error = Some(s"Invalid reviewer UI port '${remaining(1)}'.")
              }
            case option =>
              error = Some(s"Unknown or incomplete option '$option'.")
          }
        }

        error match {
          case Some(message) => Left(message)
          case None if !isLoopbackHost(host) =>
            Left(s"Reviewer UI host '$host' must resolve to a loopback address.")
          case None =>
            Try(Arguments(WorkflowId(workflowId), AgentSetId(agentSetId), inputPath, host, port))
              .toEither
              .left
              .map(error => Option(error.getMessage).getOrElse("Invalid reviewer UI argument."))
        }
      case _ => Left("Expected the 'start' command.")
    }

  private def parsePort(value: String): Option[Int] =
    Try(value.toInt).toOption.filter(port => port > 0 && port <= 65535)

  private def isLoopbackHost(host: String): Boolean =
    Try(InetAddress.getByName(host).isLoopbackAddress).getOrElse(false)

  private def readInput(path: Option[Path]): Either[String, String] =
    path match {
      case Some(value) =>
        Try(new String(Files.readAllBytes(value), StandardCharsets.UTF_8)).toEither.left.map { error =>
          s"Could not read demo input '$value': ${reasonFor(error)}"
        }
      case None =>
        Option(getClass.getClassLoader.getResourceAsStream(DefaultInputResource)) match {
          case None => Left(s"Classpath resource '$DefaultInputResource' is missing.")
          case Some(stream) =>
            try Right(new String(stream.readAllBytes(), StandardCharsets.UTF_8))
            catch {
              case error: Exception => Left(s"Could not read classpath demo input: ${reasonFor(error)}")
            } finally stream.close()
        }
    }

  private object ReviewGuardian {
    def apply(
        arguments: Arguments,
        problem: String,
        settings: PlatformSettings
    ): Behavior[Nothing] =
      Behaviors.setup[Nothing] { context =>
        implicit val executionContext: ExecutionContext = context.executionContext
        implicit val timeout: Timeout = Timeout(10.seconds)

        PlatformBootstrap.start(context, settings)
        val workflowClient = WorkflowClient(context.system)

        Try(
          LocalReviewerUiServer.start(
            host = arguments.host,
            port = arguments.port,
            workflowId = arguments.workflowId,
            gateway = ReviewerWorkflowGateway(workflowClient)
          )
        ) match {
          case Failure(error) =>
            context.log.error(
              "Could not start local reviewer UI on {}:{}: {}",
              arguments.host,
              Int.box(arguments.port),
              reasonFor(error)
            )
            context.system.terminate()
            Behaviors.stopped

          case Success(server) =>
            registerServerShutdown(context.system, server)
            workflowClient.start(arguments.workflowId, arguments.agentSetId, problem).onComplete {
              case Success(WorkflowStartReply.Accepted(workflowId, agentSetId)) =>
                Console.out.println(
                  s"Started reviewer workflow ${workflowId.value} with agent set ${agentSetId.value}."
                )
              case Success(WorkflowStartReply.AlreadyKnown(workflowId, status)) =>
                Console.out.println(
                  s"Reviewer UI resumed workflow ${workflowId.value} with status $status."
                )
              case Success(other) =>
                Console.err.println(s"Could not start reviewer workflow: $other")
              case Failure(error) =>
                Console.err.println(s"Could not start reviewer workflow: ${reasonFor(error)}")
            }
            context.log.info(
              "Local unauthenticated bank-product reviewer UI is available at {}",
              server.url
            )
            Behaviors.empty
        }
      }
  }

  private def registerServerShutdown(
      system: ActorSystem[_],
      server: LocalReviewerUiServer
  ): Unit =
    CoordinatedShutdown(system).addTask(
      CoordinatedShutdown.PhaseBeforeActorSystemTerminate,
      "stop-bank-product-reviewer-ui"
    ) { () =>
      server.stop()
      Future.successful(Done)
    }

  private def reasonFor(error: Throwable): String =
    Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
}

/** Minimal seam between browser UI and the typed workflow facade. */
private[app] trait ReviewerWorkflowGateway {
  def view(workflowId: WorkflowId): Future[WorkflowView]
  def approve(workflowId: WorkflowId, proposalId: ProposalId, comment: String): Future[HumanApprovalReply]
  def reject(workflowId: WorkflowId, proposalId: ProposalId, feedback: String): Future[HumanApprovalReply]
}

private[app] object ReviewerWorkflowGateway {
  def apply(client: WorkflowClient): ReviewerWorkflowGateway =
    new ReviewerWorkflowGateway {
      override def view(workflowId: WorkflowId): Future[WorkflowView] =
        client.view(workflowId)

      override def approve(
          workflowId: WorkflowId,
          proposalId: ProposalId,
          comment: String
      ): Future[HumanApprovalReply] =
        client.approve(
          workflowId = workflowId,
          proposalId = proposalId,
          approver = "demo-reviewer-ui",
          comment = comment
        )

      override def reject(
          workflowId: WorkflowId,
          proposalId: ProposalId,
          feedback: String
      ): Future[HumanApprovalReply] =
        client.reject(
          workflowId = workflowId,
          proposalId = proposalId,
          reviewer = "demo-reviewer-ui",
          feedback = feedback
        )
    }
}

/**
  * Small JDK HTTP server used only by the local demo. It deliberately binds to
  * a caller-selected loopback address and uses the typed client facade rather
  * than accessing actor state directly.
  */
private[app] final class LocalReviewerUiServer private (
    host: String,
    requestedPort: Int,
    workflowId: WorkflowId,
    gateway: ReviewerWorkflowGateway
) {
  private val requestTimeout = 10.seconds
  private val executor: ExecutorService = Executors.newCachedThreadPool()
  private val server = HttpServer.create(new InetSocketAddress(host, requestedPort), 0)

  server.setExecutor(executor)
  server.createContext("/", new HttpHandler {
    override def handle(exchange: HttpExchange): Unit = handleRequest(exchange)
  })

  def start(): LocalReviewerUiServer = {
    server.start()
    this
  }

  def url: String = s"http://$host:${server.getAddress.getPort}/"

  def port: Int = server.getAddress.getPort

  def stop(): Unit = {
    server.stop(0)
    executor.shutdownNow()
  }

  private def handleRequest(exchange: HttpExchange): Unit =
    try {
      (exchange.getRequestMethod, exchange.getRequestURI.getPath) match {
        case ("GET", "/") => renderDashboard(exchange)
        case ("GET", "/health") => respond(exchange, 200, "text/plain; charset=utf-8", "ok\n")
        case ("POST", "/approve") => recordApproval(exchange)
        case ("POST", "/reject") => recordRejection(exchange)
        case _ =>
          respond(exchange, 404, "text/html; charset=utf-8", ReviewerDashboardRenderer.notFound())
      }
    } catch {
      case NonFatal(error) =>
        respond(
          exchange,
          500,
          "text/html; charset=utf-8",
          ReviewerDashboardRenderer.failure("The local reviewer UI could not process this request.", reasonFor(error))
        )
    }

  private def renderDashboard(exchange: HttpExchange): Unit =
    await(gateway.view(workflowId)) match {
      case Right(view) =>
        respond(exchange, 200, "text/html; charset=utf-8", ReviewerDashboardRenderer.dashboard(view))
      case Left(error) =>
        respond(
          exchange,
          503,
          "text/html; charset=utf-8",
          ReviewerDashboardRenderer.failure("The workflow is temporarily unavailable.", error)
        )
    }

  private def recordApproval(exchange: HttpExchange): Unit =
    proposalAndComment(exchange, "Approved in local demo reviewer UI.") match {
      case Left(error) =>
        respond(exchange, 400, "text/html; charset=utf-8", ReviewerDashboardRenderer.failure("Invalid approval request.", error))
      case Right((proposalId, comment)) =>
        await(gateway.approve(workflowId, proposalId, comment)) match {
          case Right(Approved(_)) => redirectHome(exchange)
          case Right(reply: StaleProposal) => conflict(exchange, s"The proposal changed. Current proposal is ${reply.expected.value}.")
          case Right(reply: NotAwaitingApproval) => conflict(exchange, s"The workflow is no longer awaiting approval: ${reply.status}.")
          case Right(other) => conflict(exchange, s"Approval was not recorded: $other")
          case Left(error) =>
            respond(exchange, 503, "text/html; charset=utf-8", ReviewerDashboardRenderer.failure("Could not record approval.", error))
        }
    }

  private def recordRejection(exchange: HttpExchange): Unit =
    proposalAndComment(exchange, "Rejected in local demo reviewer UI.") match {
      case Left(error) =>
        respond(exchange, 400, "text/html; charset=utf-8", ReviewerDashboardRenderer.failure("Invalid rejection request.", error))
      case Right((proposalId, feedback)) =>
        await(gateway.reject(workflowId, proposalId, feedback)) match {
          case Right(Rejected(_)) => redirectHome(exchange)
          case Right(reply: StaleProposal) => conflict(exchange, s"The proposal changed. Current proposal is ${reply.expected.value}.")
          case Right(reply: NotAwaitingApproval) => conflict(exchange, s"The workflow is no longer awaiting approval: ${reply.status}.")
          case Right(other) => conflict(exchange, s"Rejection was not recorded: $other")
          case Left(error) =>
            respond(exchange, 503, "text/html; charset=utf-8", ReviewerDashboardRenderer.failure("Could not record rejection.", error))
        }
    }

  private def proposalAndComment(
      exchange: HttpExchange,
      fallbackComment: String
  ): Either[String, (ProposalId, String)] = {
    val form = parseForm(new String(exchange.getRequestBody.readAllBytes(), StandardCharsets.UTF_8))
    form.get("proposalId").filter(_.nonEmpty) match {
      case None => Left("A proposal id is required.")
      case Some(value) =>
        Try(ProposalId(value)).toEither.left.map(error => reasonFor(error)).map { proposalId =>
          val comment = form.get("comment").map(_.trim).filter(_.nonEmpty).getOrElse(fallbackComment)
          proposalId -> comment
        }
    }
  }

  private def parseForm(body: String): Map[String, String] =
    body.split("&").iterator.flatMap { pair =>
      pair.split("=", 2).toList match {
        case key :: value :: Nil => Some(decode(key) -> decode(value))
        case key :: Nil if key.nonEmpty => Some(decode(key) -> "")
        case _ => None
      }
    }.toMap

  private def decode(value: String): String =
    URLDecoder.decode(value, StandardCharsets.UTF_8)

  private def await[A](future: Future[A]): Either[String, A] =
    Try(Await.result(future, requestTimeout)).toEither.left.map(reasonFor)

  private def conflict(exchange: HttpExchange, message: String): Unit =
    respond(exchange, 409, "text/html; charset=utf-8", ReviewerDashboardRenderer.conflict(message))

  private def redirectHome(exchange: HttpExchange): Unit = {
    exchange.getResponseHeaders.set("Location", "/")
    respond(exchange, 303, "text/html; charset=utf-8", "")
  }

  private def respond(exchange: HttpExchange, status: Int, contentType: String, body: String): Unit = {
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    val headers = exchange.getResponseHeaders
    headers.set("Content-Type", contentType)
    headers.set("Cache-Control", "no-store")
    exchange.sendResponseHeaders(status, bytes.length.toLong)
    val output = exchange.getResponseBody
    try output.write(bytes)
    finally output.close()
  }

  private def reasonFor(error: Throwable): String =
    Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
}

private[app] object LocalReviewerUiServer {
  def start(
      host: String,
      port: Int,
      workflowId: WorkflowId,
      gateway: ReviewerWorkflowGateway
  ): LocalReviewerUiServer =
    new LocalReviewerUiServer(host, port, workflowId, gateway).start()
}

/** Pure, escaped HTML renderer for the local reviewer dashboard. */
private[app] object ReviewerDashboardRenderer {
  def dashboard(view: WorkflowView): String = {
    val latestRound = math.max(view.currentReviewRound, view.tasks.map(_.round).foldLeft(0)(math.max))
    val latestReviews = view.tasks.filter(task => task.round == latestRound && task.assessment.nonEmpty)
    val latestRiskConditions = latestReviews.filter(_.purpose == RiskAssessment).filter(_.assessment.exists(_.rating.value < 3))
    val latestCriticConditions = latestReviews.filter(_.purpose == Critique).filter(_.assessment.exists(_.rating.value < 3))
    val failedTasks = view.tasks.collect {
      case task @ WorkflowTaskView(_, _, Some(Failed(_, _)), _, _, _) => task
    }
    val refresh = view.status match {
      case WorkflowStatus.New | WorkflowStatus.Collaborating => "<meta http-equiv=\"refresh\" content=\"2\">"
      case _ => ""
    }

    s"""<!doctype html>
       |<html lang="en">
       |<head>
       |  <meta charset="utf-8">
       |  <meta name="viewport" content="width=device-width, initial-scale=1">
       |  $refresh
       |  <title>Bank Product Governance Review</title>
       |  <style>${styles}</style>
       |</head>
       |<body>
       |  <main>
       |    <header class="page-header">
       |      <div>
       |        <p class="eyebrow">Local unauthenticated demo</p>
       |        <h1>Bank Product Governance Review</h1>
       |        <p class="notice">No login is required for this loopback demo. A decision changes only this workflow state; it does not launch a product, execute a payment, access customer data, or authorize a tool call.</p>
       |      </div>
       |      <a class="refresh" href="/">Refresh</a>
       |    </header>
       |    ${renderHeader(view, latestRound)}
       |    ${renderStatusBanner(view)}
       |    <section class="layout">
       |      <section class="card proposal">${renderProposal(view)}</section>
       |      <aside class="card decision">${renderDecisionSnapshot(view, latestReviews)}${renderDecisionControls(view)}</aside>
       |    </section>
       |    <section class="card attention">
       |      <h2>Unresolved risks and conditions</h2>
       |      <p class="muted">This section reproduces the latest persisted reviewer justifications. It does not infer new risks from model prose.</p>
       |      ${renderConditions("Risk conditions", latestRiskConditions)}
       |      ${renderConditions("Critic conditions", latestCriticConditions)}
       |      ${renderFailures(failedTasks)}
       |    </section>
       |    <section class="card evidence">
       |      <h2>Review evidence</h2>
       |      <p class="muted">Ratings and justifications are the workflow's validated evidence. Raw model output is shown verbatim as escaped text.</p>
       |      ${renderEvidence(view, latestRound)}
       |    </section>
       |    <section class="layout">
       |      <section class="card source">${renderSourceEvidence(view)}</section>
       |      <aside class="card configuration">${renderConfiguration(view)}</aside>
       |    </section>
       |  </main>
       |</body>
       |</html>""".stripMargin
  }

  def failure(title: String, detail: String): String =
    simplePage(title, s"<p>${escape(detail)}</p><p><a class=\"refresh\" href=\"/\">Try again</a></p>")

  def conflict(message: String): String =
    simplePage("Workflow changed", s"<p>${escape(message)}</p><p><a class=\"refresh\" href=\"/\">Refresh the current review</a></p>")

  def notFound(): String =
    simplePage("Not found", "<p>This local reviewer UI only serves its configured workflow.</p><p><a class=\"refresh\" href=\"/\">Open review</a></p>")

  private def renderHeader(view: WorkflowView, latestRound: Int): String = {
    val agentSet = view.agentSetId.map(_.value).getOrElse("not started")
    s"""<section class="workflow-header">
       |  <div><span>Workflow</span><strong>${escape(view.workflowId.value)}</strong></div>
       |  <div><span>Status</span><strong class="status ${statusClass(view.status)}">${escape(statusText(view.status))}</strong></div>
       |  <div><span>Agent set</span><strong>${escape(agentSet)}</strong></div>
       |  <div><span>Review round</span><strong>${latestRoundLabel(latestRound, view.configuration)}</strong></div>
       |</section>""".stripMargin
  }

  private def renderStatusBanner(view: WorkflowView): String =
    view.reviewLoopCompletion match {
      case Some(ReviewLoopCompletion.MaxRoundsReached) =>
        "<section class=\"banner warning\"><strong>Review cap reached.</strong> The latest proposal is visible with unresolved reviewer evidence. Human approval is still required and is not implied by the cap.</section>"
      case Some(ReviewLoopCompletion.RatingsAccepted) =>
        "<section class=\"banner success\"><strong>Automated review threshold met.</strong> This only makes the proposal eligible for human decision; it is not an approval.</section>"
      case None =>
        view.status match {
          case WorkflowStatus.Collaborating =>
            "<section class=\"banner pending\"><strong>Collaboration in progress.</strong> This page refreshes every two seconds while the workflow gathers evidence.</section>"
          case WorkflowStatus.New =>
            "<section class=\"banner pending\"><strong>Starting workflow.</strong> This page refreshes every two seconds.</section>"
          case _ => ""
        }
    }

  private def renderProposal(view: WorkflowView): String =
    view.proposal match {
      case Some(proposal) =>
        s"""<h2>Proposal</h2>
           |<dl class="metadata">
           |  <dt>Proposal ID</dt><dd>${escape(proposal.id.value)}</dd>
           |  <dt>Revision</dt><dd>${proposal.revision}</dd>
           |  <dt>Model</dt><dd>${escape(proposal.model)}</dd>
           |  <dt>Created</dt><dd>${escape(Instant.ofEpochMilli(proposal.createdAtEpochMillis).toString)}</dd>
           |</dl>
           |<pre class="proposal-text">${escape(proposal.text)}</pre>""".stripMargin
      case None =>
        "<h2>Proposal</h2><p class=\"muted\">No proposal has been created yet. The workflow must complete its configured collaboration pattern first.</p>"
    }

  private def renderDecisionSnapshot(view: WorkflowView, latestReviews: Vector[WorkflowTaskView]): String = {
    val ratings =
      if (latestReviews.isEmpty) "<p class=\"muted\">No validated ratings are available in the current round.</p>"
      else latestReviews.sortBy(_.specialistId.value).map(renderRating).mkString
    s"""<h2>Decision snapshot</h2>
       |<p><strong>Completion:</strong> ${escape(completionText(view.reviewLoopCompletion))}</p>
       |<div class="ratings">$ratings</div>""".stripMargin
  }

  private def renderDecisionControls(view: WorkflowView): String =
    (view.status, view.proposal) match {
      case (WorkflowStatus.AwaitingHumanApproval, Some(proposal)) =>
        s"""<section class="decision-controls">
           |<h3>Record demo decision</h3>
           |<p class="muted">The fixed demo identity is <code>demo-reviewer-ui</code>. No authorization is performed.</p>
           |<form action="/approve" method="post">
           |  <input type="hidden" name="proposalId" value="${escapeAttribute(proposal.id.value)}">
           |  <label for="approve-comment">Approval comment</label>
           |  <textarea id="approve-comment" name="comment" rows="3" placeholder="Approved for controlled demo follow-up."></textarea>
           |  <button class="approve" type="submit">Approve proposal</button>
           |</form>
           |<form action="/reject" method="post">
           |  <input type="hidden" name="proposalId" value="${escapeAttribute(proposal.id.value)}">
           |  <label for="reject-comment">Rejection feedback</label>
           |  <textarea id="reject-comment" name="comment" rows="3" placeholder="State the required follow-up."></textarea>
           |  <button class="reject" type="submit">Reject proposal</button>
           |</form>
           |</section>""".stripMargin
      case _ =>
        "<section class=\"decision-controls\"><p class=\"muted\">Decision controls appear only when a current proposal is awaiting human approval.</p></section>"
    }

  private def renderRating(task: WorkflowTaskView): String = {
    val assessment = task.assessment.getOrElse(
      throw new IllegalStateException("rating rendering requires a validated assessment")
    )
    s"""<article class="rating rating-${assessment.rating.value}">
       |  <p class="role">${escape(task.specialistId.value)}</p>
       |  <p><strong>${assessment.rating.value} / 3 · ${escape(ratingLabel(assessment.rating.value))}</strong></p>
       |  <p class="muted">${escape(purposeLabel(task.purpose))}</p>
       |  <p>${escape(assessment.justification)}</p>
       |</article>""".stripMargin
  }

  private def renderConditions(title: String, tasks: Vector[WorkflowTaskView]): String =
    if (tasks.isEmpty)
      s"<section class=\"condition-group\"><h3>${escape(title)}</h3><p class=\"muted\">No current $title were recorded.</p></section>"
    else
      s"""<section class="condition-group">
         |<h3>${escape(title)}</h3>
         |${tasks.sortBy(_.specialistId.value).map { task =>
             val assessment = task.assessment.getOrElse(
               throw new IllegalStateException("condition rendering requires a validated assessment")
             )
             s"""<article class="condition rating-${assessment.rating.value}">
                |<p><strong>${escape(task.specialistId.value)} · ${assessment.rating.value} / 3 · ${escape(ratingLabel(assessment.rating.value))}</strong></p>
                |<p>${escape(assessment.justification)}</p>
                |</article>""".stripMargin
           }.mkString}
         |</section>""".stripMargin

  private def renderFailures(tasks: Vector[WorkflowTaskView]): String =
    if (tasks.isEmpty) ""
    else {
      val entries = tasks.sortBy(task => (task.round, task.specialistId.value)).map { task =>
        task.outcome match {
          case Some(Failed(reason, retryable)) =>
            s"<li><strong>${escape(task.specialistId.value)}</strong>: ${escape(reason)} (retryable: $retryable)</li>"
          case _ => ""
        }
      }.mkString
      s"<section class=\"condition-group failures\"><h3>Failed specialist work</h3><ul>$entries</ul></section>"
    }

  private def renderEvidence(view: WorkflowView, latestRound: Int): String =
    if (view.tasks.isEmpty) "<p class=\"muted\">No specialist tasks have been scheduled yet.</p>"
    else
      view.tasks
        .groupBy(_.round)
        .toVector
        .sortBy(_._1)
        .map { case (round, tasks) =>
          val open = if (round == latestRound) " open" else ""
          s"""<details class="round"$open>
             |  <summary>Round $round · ${tasks.size} task${if (tasks.size == 1) "" else "s"}</summary>
             |  ${tasks.sortBy(_.specialistId.value).map(renderTask).mkString}
             |</details>""".stripMargin
        }
        .mkString

  private def renderTask(task: WorkflowTaskView): String = {
    val assessment = task.assessment.map { value =>
      s"""<section class="assessment rating-${value.rating.value}">
         |<p><strong>Validated rating: ${value.rating.value} / 3 · ${escape(ratingLabel(value.rating.value))}</strong></p>
         |<p>${escape(value.justification)}</p>
         |</section>""".stripMargin
    }.getOrElse("")
    val outcome = task.outcome match {
      case None => "<p class=\"muted\">Outcome: pending</p>"
      case Some(Succeeded(answer, model)) =>
        s"""<p class="outcome success-text">Outcome: completed by ${escape(model)}</p>
           |<details class="raw"><summary>Raw model response</summary><pre>${escape(answer)}</pre></details>""".stripMargin
      case Some(Failed(reason, retryable)) =>
        s"<p class=\"outcome error-text\">Outcome: failed (${escape(reason)}; retryable: $retryable)</p>"
    }
    s"""<article class="task">
       |  <h3>${escape(task.specialistId.value)}</h3>
       |  <p class="muted">${escape(purposeLabel(task.purpose))} · round ${task.round} · task ${escape(task.taskId.value)}</p>
       |  $assessment
       |  $outcome
       |</article>""".stripMargin
  }

  private def renderSourceEvidence(view: WorkflowView): String =
    view.sourceBrief match {
      case Some(source) =>
        s"""<h2>Submitted source evidence</h2>
           |<p class="muted">This is the original persisted workflow input. It is displayed as submitted evidence, not as independently verified citations.</p>
           |<pre>${escape(source)}</pre>""".stripMargin
      case None =>
        "<h2>Submitted source evidence</h2><p class=\"muted\">No source brief is available until the workflow starts.</p>"
    }

  private def renderConfiguration(view: WorkflowView): String = {
    val configuration = view.configuration match {
      case Some(value) =>
        val rounds = value.maxReviewRounds.map(_.toString).getOrElse("not applicable")
        val threshold = value.minimumAcceptedRating.map(value => s"${value.value} / 3").getOrElse("not applicable")
        s"""<dl class="metadata">
           |  <dt>Agent set</dt><dd>${escape(view.agentSetId.map(_.value).getOrElse("unknown"))}</dd>
           |  <dt>Persisted revision</dt><dd>${escape(value.agentSetRevision)}</dd>
           |  <dt>Collaboration</dt><dd>${escape(value.collaborationKind)}</dd>
           |  <dt>Max review rounds</dt><dd>$rounds</dd>
           |  <dt>Review threshold</dt><dd>$threshold</dd>
           |</dl>""".stripMargin
      case None => "<p class=\"muted\">Configuration snapshot is not available until the workflow starts.</p>"
    }
    s"<h2>Persisted configuration snapshot</h2><p class=\"muted\">These values come from the agent-set snapshot stored when this workflow started, not current live HOCON.</p>$configuration"
  }

  private def latestRoundLabel(
      latestRound: Int,
      configuration: Option[WorkflowConfigurationView]
  ): String = {
    val cap = configuration.flatMap(_.maxReviewRounds).map(value => s" / $value").getOrElse("")
    s"$latestRound$cap"
  }

  private def statusText(status: WorkflowStatus): String = status match {
    case WorkflowStatus.New => "Starting"
    case WorkflowStatus.Collaborating => "Collaboration in progress"
    case WorkflowStatus.AwaitingHumanApproval => "Awaiting human decision"
    case WorkflowStatus.Approved(approver, comment) => s"Approved by $approver: $comment"
    case WorkflowStatus.Rejected(reviewer, feedback) => s"Rejected by $reviewer: $feedback"
    case WorkflowStatus.Failed(reason) => s"Failed: $reason"
  }

  private def statusClass(status: WorkflowStatus): String = status match {
    case WorkflowStatus.Approved(_, _) => "approved"
    case WorkflowStatus.Rejected(_, _) | WorkflowStatus.Failed(_) => "rejected"
    case WorkflowStatus.AwaitingHumanApproval => "waiting"
    case _ => "pending"
  }

  private def completionText(completion: Option[ReviewLoopCompletion]): String = completion match {
    case Some(ReviewLoopCompletion.RatingsAccepted) => "Ratings accepted; human decision required"
    case Some(ReviewLoopCompletion.MaxRoundsReached) => "Maximum review rounds reached; human decision required"
    case None => "Review loop has not completed"
  }

  private def ratingLabel(value: Int): String = value match {
    case 1 => "Not accepted — blocking / unresolved"
    case 2 => "Conditional — human attention required"
    case 3 => "Accepted by reviewer"
    case _ => "Unknown rating"
  }

  private def purposeLabel(purpose: WorkflowTaskPurpose): String = purpose match {
    case WorkflowTaskPurpose.InitialProposal => "Initial proposal"
    case WorkflowTaskPurpose.RevisedProposal => "Revised proposal"
    case WorkflowTaskPurpose.Critique => "Idea critique"
    case WorkflowTaskPurpose.RiskAssessment => "Risk assessment"
    case WorkflowTaskPurpose.Contribution => "Specialist contribution"
  }

  private def simplePage(title: String, body: String): String =
    s"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>${escape(title)}</title><style>${styles}</style></head><body><main><section class="card simple"><p class="eyebrow">Local unauthenticated demo</p><h1>${escape(title)}</h1>$body</section></main></body></html>"""

  private[app] def escape(value: String): String =
    value.flatMap {
      case '&' => "&amp;"
      case '<' => "&lt;"
      case '>' => "&gt;"
      case '"' => "&quot;"
      case '\'' => "&#39;"
      case value => value.toString
    }

  private def escapeAttribute(value: String): String = escape(value)

  private val styles: String =
    """
      |:root { color-scheme: light; font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background: #f4f7fb; color: #172033; }
      |* { box-sizing: border-box; }
      |body { margin: 0; background: #f4f7fb; }
      |main { max-width: 1400px; margin: 0 auto; padding: 28px 20px 48px; }
      |h1, h2, h3, p { margin-top: 0; }
      |h1 { margin-bottom: 8px; font-size: clamp(1.75rem, 3vw, 2.5rem); }
      |h2 { font-size: 1.2rem; margin-bottom: 12px; }
      |h3 { font-size: 1rem; margin-bottom: 8px; }
      |.page-header { display: flex; gap: 24px; justify-content: space-between; align-items: flex-start; margin-bottom: 18px; }
      |.eyebrow { color: #3155a6; font-size: .78rem; font-weight: 700; letter-spacing: .08em; text-transform: uppercase; }
      |.notice { max-width: 900px; color: #4e5a70; line-height: 1.5; }
      |.refresh, button { display: inline-block; border: 0; border-radius: 8px; padding: 10px 14px; color: white; background: #3155a6; font: inherit; font-weight: 700; text-decoration: none; cursor: pointer; }
      |.refresh:hover, button:hover { background: #213c7c; }
      |.workflow-header { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 12px; margin-bottom: 16px; }
      |.workflow-header div, .card { border: 1px solid #d9e1ef; border-radius: 12px; background: white; box-shadow: 0 2px 12px rgba(36, 54, 92, .05); }
      |.workflow-header div { padding: 12px; }
      |.workflow-header span { display: block; color: #66738c; font-size: .78rem; margin-bottom: 4px; }
      |.workflow-header strong { overflow-wrap: anywhere; }
      |.status.approved, .success-text { color: #087443; }
      |.status.rejected, .error-text { color: #b42318; }
      |.status.waiting { color: #8b5500; }
      |.status.pending { color: #3155a6; }
      |.banner { margin: 0 0 16px; padding: 14px 16px; border-radius: 10px; line-height: 1.45; }
      |.banner.warning { background: #fff4d6; color: #704400; border: 1px solid #f0c36d; }
      |.banner.success { background: #e6f7ee; color: #075b33; border: 1px solid #8bdbaf; }
      |.banner.pending { background: #e9f0ff; color: #213c7c; border: 1px solid #b7c9f6; }
      |.layout { display: grid; grid-template-columns: minmax(0, 2fr) minmax(280px, 1fr); gap: 16px; margin-bottom: 16px; }
      |.card { padding: 20px; margin-bottom: 16px; }
      |.layout .card { margin-bottom: 0; }
      |.metadata { display: grid; grid-template-columns: 130px 1fr; gap: 7px 12px; margin: 0 0 16px; }
      |.metadata dt { color: #66738c; font-weight: 700; }
      |.metadata dd { margin: 0; overflow-wrap: anywhere; }
      |pre { margin: 0; padding: 14px; border: 1px solid #dce4f2; border-radius: 8px; background: #f8faff; color: #1e293b; font: .84rem/1.5 ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; white-space: pre-wrap; overflow-wrap: anywhere; }
      |.proposal-text { max-height: 640px; overflow: auto; }
      |.muted { color: #66738c; line-height: 1.45; }
      |.ratings { display: grid; gap: 10px; }
      |.rating, .condition, .assessment { border-left: 4px solid #94a3b8; border-radius: 7px; background: #f8faff; padding: 10px 12px; margin-bottom: 10px; }
      |.rating-1 { border-left-color: #c5362f; background: #fff1f0; }
      |.rating-2 { border-left-color: #d68a00; background: #fff8e8; }
      |.rating-3 { border-left-color: #1f8a56; background: #edf9f2; }
      |.role { color: #3155a6; font-weight: 800; margin-bottom: 4px; }
      |.decision-controls { margin-top: 20px; padding-top: 18px; border-top: 1px solid #d9e1ef; }
      |form { margin: 14px 0 0; }
      |label { display: block; font-weight: 700; margin-bottom: 6px; }
      |textarea { display: block; width: 100%; border: 1px solid #b8c5dc; border-radius: 8px; padding: 9px; font: inherit; resize: vertical; }
      |button { margin-top: 8px; }
      |button.reject { background: #9f2f2a; }
      |button.reject:hover { background: #7a201e; }
      |.condition-group { margin-top: 16px; }
      |.condition-group ul { padding-left: 20px; }
      |details.round { border-top: 1px solid #d9e1ef; padding: 12px 0; }
      |details.round:first-of-type { border-top: 0; }
      |summary { cursor: pointer; color: #213c7c; font-weight: 800; }
      |.task { border: 1px solid #dce4f2; border-radius: 10px; padding: 14px; margin-top: 12px; }
      |.task h3 { overflow-wrap: anywhere; }
      |.raw { margin-top: 12px; }
      |.raw summary { font-size: .9rem; }
      |.raw pre { margin-top: 8px; max-height: 380px; overflow: auto; }
      |.simple { max-width: 760px; margin: 70px auto; }
      |@media (max-width: 850px) { .page-header { display: block; } .page-header .refresh { margin-top: 8px; } .workflow-header, .layout { grid-template-columns: 1fr; } .layout .card { margin-bottom: 16px; } }
      |""".stripMargin
}
