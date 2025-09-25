ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / scalaVersion := "2.13.10"  // Use Scala 2.13.x for Spark 3.3.0

lazy val root = (project in file("."))
  .settings(
    name := "scala",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % "3.3.0",  // Spark Core dependency
      "org.apache.spark" %% "spark-sql" % "3.3.0",    // Spark SQL dependency
      "org.scalatest"    %% "scalatest"  % "3.2.19" % Test    )
  )