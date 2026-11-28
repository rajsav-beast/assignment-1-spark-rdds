ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version := "1.0.0"
ThisBuild / organization := "student.assignment"

lazy val root = (project in file("."))
  .settings(
    name := "student-academic-performance-rdds",
    libraryDependencies += "org.apache.spark" %% "spark-core" % "3.5.5" % Provided
  )
