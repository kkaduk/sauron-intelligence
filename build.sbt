ThisBuild / organization := "io.github.multiagent"
ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version := "0.1.0-SNAPSHOT"

val pekkoVersion = "1.7.0"
val pekkoPersistenceJdbcVersion = "1.3.0"
val slickVersion = "3.5.1"
val openAiScalaClientVersion = "1.3.0"

lazy val root = (project in file("."))
  .settings(
    name := "multiagent-platform",
    scalacOptions ++= Seq(
      "-deprecation",
      "-feature",
      "-unchecked",
      "-Xlint:_",
      "-Wconf:cat=deprecation:s"
    ),
    libraryDependencies ++= Seq(
      "org.apache.pekko" %% "pekko-actor-typed" % pekkoVersion,
      "org.apache.pekko" %% "pekko-cluster-typed" % pekkoVersion,
      "org.apache.pekko" %% "pekko-cluster-sharding-typed" % pekkoVersion,
      "org.apache.pekko" %% "pekko-persistence-typed" % pekkoVersion,
      "org.apache.pekko" %% "pekko-persistence-query" % pekkoVersion,
      "org.apache.pekko" %% "pekko-serialization-jackson" % pekkoVersion,
      "org.apache.pekko" %% "pekko-persistence-jdbc" % pekkoPersistenceJdbcVersion,
      "com.typesafe.slick" %% "slick" % slickVersion,
      "com.typesafe.slick" %% "slick-hikaricp" % slickVersion,
      "com.h2database" % "h2" % "2.3.232",
      "org.postgresql" % "postgresql" % "42.7.8",
      // Use the Pekko transport flavor. The Cequence streaming API remains
      // Akka-typed, so this baseline intentionally uses only non-streaming calls.
      ("io.cequence" %% "openai-scala-client" % openAiScalaClientVersion)
        .exclude("io.cequence", "ws-client-play-akka_2.13")
        .exclude("io.cequence", "ws-client-core-akka_2.13"),
      "io.cequence" %% "ws-client-play-pekko" % "1.0.0",
      "org.apache.pekko" %% "pekko-actor-testkit-typed" % pekkoVersion % Test,
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    Test / parallelExecution := false
  )
