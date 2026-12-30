package io.github.multiagent.platform.app

import com.typesafe.config.ConfigFactory
import io.github.multiagent.platform.domain.{AgentSetId, ExternalWorldConnectionId, SpecialistId}
import io.github.multiagent.platform.domain.CollaborationPattern.{ParallelSynthesis, ProposalReviewLoop}
import io.github.multiagent.platform.domain.ReviewRating

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class PlatformSettingsSpec extends AnyFunSuite with Matchers {
  test("loads named specialist sets, dedicated external worlds, and collaboration patterns") {
    val settings = PlatformSettings.load(ConfigFactory.load())
    val team = settings.workflow.agentSets(AgentSetId("solution-team"))

    settings.externalWorlds.keySet should contain(ExternalWorldConnectionId("research"))
    team.specialists.keySet shouldBe Set(
      SpecialistId("researcher"),
      SpecialistId("critic"),
      SpecialistId("synthesizer")
    )
    team.specialists(SpecialistId("researcher")).externalWorld.connectionId shouldBe
      ExternalWorldConnectionId("research")
    team.collaboration shouldBe a[ParallelSynthesis]
    team.approval.required shouldBe true
  }

  test("rejects an MCP connection that has no endpoint") {
    val config = ConfigFactory
      .parseString(
        """
          |multiagent.external-worlds.research.kind = "mcp-streamable-http"
          |multiagent.external-worlds.research.endpoint = ""
          |""".stripMargin
      )
      .withFallback(ConfigFactory.load())
      .resolve()

    an[IllegalArgumentException] shouldBe thrownBy(PlatformSettings.load(config))
  }

  test("loads the bank-product demo with two critics, a risk reviewer, and a five-round gate") {
    val settings = PlatformSettings.load(ConfigFactory.load("application-bank-product-demo.conf"))
    val team = settings.workflow.agentSets(AgentSetId("bank-product-legislation-demo"))

    team.specialists.keySet shouldBe Set(
      SpecialistId("idea-creator"),
      SpecialistId("idea-critic-regulatory"),
      SpecialistId("idea-critic-commercial"),
      SpecialistId("risk-agent")
    )
    team.approval.required shouldBe true
    team.collaboration match {
      case loop: ProposalReviewLoop =>
        loop.creator shouldBe SpecialistId("idea-creator")
        loop.critics shouldBe Vector(
          SpecialistId("idea-critic-regulatory"),
          SpecialistId("idea-critic-commercial")
        )
        loop.riskReviewer shouldBe SpecialistId("risk-agent")
        loop.maxReviewRounds shouldBe 5
        loop.minimumAcceptedRating shouldBe ReviewRating.Moderate
      case other => fail(s"expected proposal review loop, got $other")
    }
    team.specialists.values.foreach { specialist =>
      specialist.externalWorld.toolPolicy.allowedTools shouldBe empty
      settings.externalWorlds(specialist.externalWorld.connectionId).kind shouldBe "disabled"
    }
  }
}
