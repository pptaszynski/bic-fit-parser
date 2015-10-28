import NativePackagerHelper._

name := """bic-fit-parser"""
organization := "cc.ptaszynski"

version := "1.1"

scalaVersion := "2.11.7"

scalacOptions := Seq("-unchecked", "-deprecation", "-encoding", "utf8")

unmanagedBase := baseDirectory.value / "lib"

libraryDependencies ++= {
  val akkaV       = "2.3.11"
  val akkaStreamV = "1.0-RC4"
  val scalaTestV  = "2.2.5"
  val json4sNative = "org.json4s" %% "json4s-native" % "3.+"
  val json4sJackson = "org.json4s" %% "json4s-jackson" % "3.+"

  Seq(
    "com.typesafe.akka" %% "akka-actor" % akkaV,
    "com.typesafe.akka" %% "akka-stream-experimental"             % akkaStreamV,
    "com.typesafe.akka" %% "akka-http-core-experimental"          % akkaStreamV,
    "com.typesafe.akka" %% "akka-http-experimental"         % akkaStreamV,
    "com.typesafe.akka" %% "akka-http-spray-json-experimental"    % akkaStreamV,
    "com.typesafe.akka" %% "akka-http-testkit-experimental" % akkaStreamV,
    "com.typesafe.akka" %% "akka-testkit" % akkaV % "test",
    "org.scalatest" %% "scalatest" % "2.2.4" % "test",
    json4sNative,
    json4sJackson)
}

enablePlugins(DockerPlugin)
enablePlugins(JavaServerAppPackaging)

maintainer in Docker := "Pawel Ptaszynski <pawel@ptaszynski.cc>"

dockerBaseImage := "java"

dockerExposedPorts := Seq(9000) // Ports to expose from container for Docker container linking

dockerExposedVolumes := Seq("/opt/docker/logs") // Data volumes to make available in image

mainClass in Compile := Some("com.bodyicoach.fit.ApplicationMain")

mappings in Universal ++= {
  directory("scripts") ++
  // copy configuration files to config directory
  contentOf("src/main/resources").toMap.mapValues("config/" + _)
}
// add 'config' directory first in the classpath of the start script,
// an alternative is to set the config file locations via CLI parameters
// when starting the application
scriptClasspath := Seq("../config/") ++ scriptClasspath.value