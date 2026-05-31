name := "monix-log-demo"
version := "0.1.0"
scalaVersion := "2.13.12"

libraryDependencies ++= Seq(
  "io.monix"      %% "monix"       % "3.4.1",
  "org.typelevel" %% "cats-effect" % "2.5.5"
)

scalacOptions ++= Seq("-feature", "-deprecation")
