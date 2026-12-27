ThisBuild / organization := "net.imadz"
ThisBuild / organizationName := "MadPolaris"
ThisBuild / organizationHomepage := Some(url("https://github.com/MadPolaris"))
ThisBuild / scalaVersion := "2.13.14"
ThisBuild / versionScheme := Some("early-semver")
ThisBuild / libraryDependencySchemes += "org.scala-lang.modules" %% "scala-xml" % VersionScheme.Always

lazy val root = (project in file(".")).settings(name := "monarch-persistence")

// Deliberately resolves the public candidate artifact, not dependsOn(root) or test classes.
// The explicit sources are standalone fixture/consumer entrypoints, not library code.
lazy val examples = (project in file("examples")).settings(
  name := "monarch-recoverable-examples",
  publish / skip := true,
  mimaPreviousArtifacts := Set.empty,
  Compile / scalacOptions ++= Seq("-target:11", "-deprecation", "-feature", "-unchecked", "-Xlint"),
  Compile / run / fork := true,
  Compile / unmanagedSources ++= {
    val fixtures = baseDirectory.value.getParentFile / "src" / "test" / "scala" / "net" / "imadz" / "monarch" / "persistence"
    Seq("ExternalTaskServiceFixture.scala", "SerializedValidationJournal.scala", "ManagedOperationJvmHost.scala",
      "CompleteWorkflowProgram.scala", "CompleteWorkflowJvmHost.scala").map(fixtures / _)
  },
  resolvers ++= sys.props.get("monarch.example.repository").toSeq.map("monarch-r1-example" at _),
  resolvers ++= sys.props.get("monarch.core.repository").toSeq.map("monarch-core-example" at _),
  libraryDependencies ++= Seq(
    "net.imadz" %% "monarch-persistence" % sys.props.getOrElse("monarch.example.version", "0.3.0"),
    "ch.qos.logback" % "logback-classic" % "1.2.13"
  )
)

licenses := List("Apache-2.0" -> url("http://www.apache.org/licenses/LICENSE-2.0"))
Compile / packageBin / mappings += baseDirectory.value / "LICENSE" -> "META-INF/LICENSE"
Compile / packageSrc / mappings += baseDirectory.value / "LICENSE" -> "META-INF/LICENSE"

ThisBuild / homepage := Some(url("https://github.com/MadPolaris/monarch-persistence"))
ThisBuild / scmInfo := Some(
  ScmInfo(
    url("https://github.com/MadPolaris/monarch-persistence"),
    "git@github.com:MadPolaris/monarch-persistence.git"
  ))
ThisBuild / developers := List(
  Developer(
    "MadPolaris",
    "MadPolaris Team",
    "zhongdj@gmail.com",
    url("https://github.com/MadPolaris")
  ))
ThisBuild / sonatypeCredentialHost := "central.sonatype.com"
// Version is derived from git tags by sbt-dynver (via sbt-ci-release):
// push a tag like v0.2 to release that version. Lockstep with the family.

val akkaVersion = "2.6.20"
val akkaPersistenceJdbcVersion = "5.1.0"
val akkaProjectionVersion = "1.2.5"
val postgresDriverVersion = "42.7.15"
val hikariCpVersion = "5.1.0"
val h2Version = "2.2.224"
val playVersion = "2.8.19"
val testcontainersVersion = "1.19.8"

mimaPreviousArtifacts := Set("net.imadz" %% "monarch-persistence" % "0.2")

resolvers ++= sys.props.get("monarch.core.repository").toSeq.map("monarch-candidate" at _)

resolvers ++= Seq(
  "Aliyun" at "https://maven.aliyun.com/repository/public/"
)

// Strict -release:11 -Werror for all v0.4 main & test code; silence only pre-existing warnings in legacy files
// scheduled for Wave 2a2-2c retirement so legacy files stay untouched in Wave 2a1 (and MiMa 0.2 stays intact).
Compile / scalacOptions ++= Seq(
  "-release:11",
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Xlint",
  "-Wconf:src=.*/persistence/(RunSubmission|batch/BatchCoordinator|delivery/DeliveryClient|delivery/DeliveryValidation|PersistenceCompatibilitySpec|PersistenceLifecycleSpec|RemoteCommandCompatibilitySpec)\\.scala&cat=unused:s",
  "-Wconf:src=.*/persistence/resource/ResourceCoordinator\\.scala&msg=already introduced in an enclosing scope:s",
  "-Wconf:src=.*/persistence/(DeliveryRecoverySpec|OperationRecoverySpec)\\.scala&msg=outer reference in this type test:s",
  "-Werror"
)
Compile / javacOptions ++= Seq("--release", "11")
coverageExcludedPackages := ".*\\.proto\\..*"

Compile / PB.targets := Seq(scalapb.gen() -> (Compile / sourceManaged).value / "protobuf")

libraryDependencies ++= Seq(
  "com.thesamet.scalapb" %% "scalapb-runtime" % "0.11.14" % "protobuf",
  "net.imadz" %% "monarch-core" % sys.props.getOrElse("monarch.core.version", "0.3.0+10-f045917d-SNAPSHOT"),
  "com.typesafe.akka" %% "akka-actor-typed" % akkaVersion,
  "com.typesafe.akka" %% "akka-persistence-typed" % akkaVersion,
  "com.typesafe.akka" %% "akka-persistence-query" % akkaVersion,
  "com.typesafe.akka" %% "akka-stream" % akkaVersion,
  "com.typesafe.akka" %% "akka-serialization-jackson" % akkaVersion,
  "com.typesafe.akka" %% "akka-cluster-sharding-typed" % akkaVersion,
  "com.lightbend.akka" %% "akka-persistence-jdbc" % akkaPersistenceJdbcVersion,
  "com.lightbend.akka" %% "akka-projection-eventsourced" % akkaProjectionVersion,
  "com.lightbend.akka" %% "akka-projection-jdbc" % akkaProjectionVersion,
  "com.h2database" % "h2" % h2Version,
  "org.postgresql" % "postgresql" % postgresDriverVersion,
  "com.zaxxer" % "HikariCP" % hikariCpVersion,
  "com.typesafe.play" %% "play-json" % "2.9.4",
  "com.typesafe.play" %% "play-akka-http-server" % playVersion,
  "com.typesafe.akka" %% "akka-actor-testkit-typed" % akkaVersion % Test,
  "com.typesafe.akka" %% "akka-persistence-testkit" % akkaVersion % Test,
  "com.typesafe.akka" %% "akka-stream-testkit" % akkaVersion % Test,
  "com.lightbend.akka" %% "akka-projection-testkit" % akkaProjectionVersion % Test,
  "org.testcontainers" % "postgresql" % testcontainersVersion % Test,
  "org.scalatest" %% "scalatest" % "3.2.18" % Test,
  "ch.qos.logback" % "logback-classic" % "1.2.13" % Test
)
