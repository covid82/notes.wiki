# Script 2
... where we extend the service to initialize the app with IP mapping and start serving requests providing country code by IP address!

* Switch to master branch, pull changes and create a new git branch LOCATOR-2 from master;

* Let's create a package object in org.covid82.locator and create several type aliases:
  ```scala
  package org.covid82

  package object locator {
    type CountryCode = String
    type IpRange = (BigInt, BigInt)
    type IpRecord = (IpRange, CountryCode)
    type IpRegistry = IndexedSeq[IpRecord]

    case class RipeConfig(
      path: String,
      host: String,
      port: Int,
      user: String,
      pass: String
    )
  }
  ```

* We will need an FTP library. So let's update build.sbt:
  ```
  val Fs2FtpVersion = "0.4.0"

    libraryDependencies ++= Seq(
      // ...
      "com.github.regis-leray" %% "fs2-ftp" % Fs2FtpVersion
      // ...
  ```

* Now let's create class RipeRegistryDownloader in the same package:
  ```scala
  package org.covid82.locator

  import cats.effect.{Async, ContextShift}
  import fs2.Stream
  import ray.fs2.ftp.Ftp
  import ray.fs2.ftp.Ftp.connect
  import ray.fs2.ftp.settings.FtpCredentials.credentials
  import ray.fs2.ftp.settings.FtpSettings
  import scala.concurrent.{ExecutionContextExecutor => ECE}

  class RipeRegistryDownloader[F[_]](config: RipeConfig) {
    protected def download(implicit ec: ECE, cs: ContextShift[F], as: Async[F]): Stream[F, String] = {
      val credential = credentials(config.user, config.pass)
      val settings = FtpSettings(config.host, config.port, credential)
      for {
        client <- Stream.resource(connect[F](settings))
        stream <- Ftp.readFile[F](config.path)(client)
          .through(fs2.text.utf8Decode)
          .through(fs2.text.lines)
      } yield stream
    }
  }
  ```

* Let's quickly check that it actually works:
  ```scala
  import cats.syntax.functor._
  import cats.effect.IO
  import cats.effect.IOApp
  import cats.effect.ExitCode
  import scala.concurrent.ExecutionContext

  object RipeRegistryDownloader extends IOApp {
    implicit val ece: ECE = ExecutionContext.global

    override def run(args: List[String]): IO[ExitCode] = {
      val ripeConfig = RipeConfig(
        path = "/pub/stats/ripencc/delegated-ripencc-latest",
        host = "ftp.ripe.net", port = 21,
        user = "anonymous", pass = ""
      )
      for {
        s <- new RipeRegistryDownloader[IO](ripeConfig).download.take(10)
        _ <- Stream.eval_(IO(println(s)))
      } yield s
    }.compile.drain.as(ExitCode.Success)
  }
  ```

* Let's run it. The app should print something like this:
  ```
  2|ripencc|1589925599|139432|19830705|20200519|+0200
  ripencc|*|ipv4|*|81816|summary
  ripencc|*|asn|*|36068|summary
  ripencc|*|ipv6|*|21548|summary
  ripencc|FR|ipv4|2.0.0.0|1048576|20100712|allocated
  ripencc|EU|ipv4|2.16.0.0|524288|20100910|allocated
  ripencc|GB|ipv4|2.24.0.0|524288|20100921|allocated
  ripencc|IT|ipv4|2.32.0.0|1048576|20100429|allocated
  ripencc|AE|ipv4|2.48.0.0|262144|20100528|allocated
  ripencc|IL|ipv4|2.52.0.0|262144|20100809|allocated
  ```
