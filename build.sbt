ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "2.12.18"

lazy val root = (project in file("."))
  .settings(
    name := "spark-kafka-protobuf"
  )

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.5.1",
  "org.apache.spark" %% "spark-sql" % "3.5.1",
  "org.apache.spark" %% "spark-protobuf" % "3.5.1",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.1",

  "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.15.2",

  // ScalaPB runtime
  "com.thesamet.scalapb" %% "scalapb-runtime" % "0.11.6",

  // ScalaPB compiler plugin (required)
  "com.thesamet.scalapb" %% "compilerplugin" % "0.11.7"
)
