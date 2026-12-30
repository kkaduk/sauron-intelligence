package io.github.multiagent.platform.app

import org.apache.pekko.actor.typed.{ActorSystem, Behavior}
import org.apache.pekko.actor.typed.scaladsl.Behaviors

import scala.concurrent.Await
import scala.concurrent.duration.Duration

object Main {
  def main(args: Array[String]): Unit = {
    val config = EnvironmentOverrides.load(sys.env)
    val settings = PlatformSettings.load(config)
    val system = ActorSystem[Nothing](Guardian(settings), "multiagent", config)
    // Pekko's infrastructure threads are daemon threads. Keeping the main
    // thread here makes `sbt run` and a deployed JVM live until coordinated
    // shutdown is requested (for example, by SIGTERM).
    Await.result(system.whenTerminated, Duration.Inf)
  }
}

object Guardian {
  def apply(settings: PlatformSettings): Behavior[Nothing] =
    Behaviors.setup[Nothing] { context =>
      PlatformBootstrap.start(context, settings)
      Behaviors.empty
    }
}
