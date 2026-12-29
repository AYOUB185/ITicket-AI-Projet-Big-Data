// ITicket AI — jobs Spark en Scala (batch, streaming, ML, Gold)
ThisBuild / organization := "ma.emsi"
ThisBuild / version      := "1.0.0"
ThisBuild / scalaVersion := "2.12.18"

val sparkVersion = "3.5.3"
val deltaVersion = "3.2.1"

lazy val root = (project in file("."))
  .settings(
    name := "iticket-spark",
    libraryDependencies ++= Seq(
      // "provided" : fournis par l'image Spark (infra/spark/Dockerfile)
      "org.apache.spark" %% "spark-sql"   % sparkVersion % Provided,
      "org.apache.spark" %% "spark-mllib" % sparkVersion % Provided,
      "io.delta"         %% "delta-spark" % deltaVersion % Provided,
      "org.scalatest"    %% "scalatest"   % "3.2.19"     % Test
    ),
    // Les tests ont besoin des dépendances "provided" sur le classpath
    Test / fork := true,
    Test / javaOptions ++= Seq(
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED"
    ),
    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-encoding", "UTF-8")
  )
