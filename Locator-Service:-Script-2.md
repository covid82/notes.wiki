In this episode we:
* extend the service so that it initialized itself with current RIPE IP mapping on startup!

# Script 2

* Export workspace directory path:
  ```
  export WORKSPACE_DIR=$HOME/dev/workspaces
  ```

* Switch to master branch, pull changes and create a new git branch LOCATOR-2 from master;

* Open `Jenkinsfile` file, find `jx promote` and add `--no-wait=true --no-poll=true` so that the command look like this:
  ```
  sh "jx promote -b --all-auto --timeout 1h --no-wait=true --no-poll=true --version \$(cat ../../VERSION)"
  ```

* Let's create a package object in org.covid82.locator and create several type aliases:
  ```scala
  package org.covid82

  package object locator {
    type CountryCode = String
    type IpRange = (BigInt, BigInt)
    type IpRecord = (IpRange, CountryCode)
    type IpRegistry = IndexedSeq[IpRecord]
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

* Now let's create class `FtpRegistryLoader` in the same package:
  ```scala
  package org.covid82.locator

  import cats.effect.{Async, ContextShift}
  import fs2.Stream
  import ray.fs2.ftp.Ftp
  import ray.fs2.ftp.Ftp.connect
  import ray.fs2.ftp.settings.FtpCredentials.credentials
  import ray.fs2.ftp.settings.FtpSettings
  import scala.concurrent.{ExecutionContextExecutor => ECE}

  case class FtpConfig(
    path: String,
    host: String,
    port: Int,
    user: String,
    pass: String
  )

  class FtpRegistryLoader[F[_]](config: FtpConfig) {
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

  case class FtpConfig(
    path: String,
    host: String,
    port: Int,
    user: String,
    pass: String
  )

  object FtpRegistryLoader extends IOApp {
    implicit val ece: ECE = ExecutionContext.global

    override def run(args: List[String]): IO[ExitCode] = {
      val ftpConfig = FtpConfig(
        path = "/pub/stats/ripencc/delegated-ripencc-latest",
        host = "ftp.ripe.net", port = 21,
        user = "anonymous", pass = ""
      )
      for {
        s <- new FtpRegistryLoader[IO](ftpConfig).download.take(10)
        _ <- Stream.eval_(IO(println(s)))
      } yield s
    }.compile.drain.as(ExitCode.Success)
  }
  ```

* Let's run it.
  > If you have an error saying that `FtpRegistryLoader` is not found please restart Idea. It should resolve the problem.

  The app should print something like this:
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

* Let's add case class `RipeRecord` to our package object and define a couple of methods on it 
  * `range` that would create and return IpRange instance in case the `typ` is `ipv4` (we will not cover other types in this example);
  * `ipToBigInt` a methods on companion object that would convert IP address to BigInt;
  here is the code:
  ```scala
  case class RipeRecord(
    registry: String,
    cc: String,
    typ: String,
    start: String,
    value: String,
    date: String,
    status: String,
    extensions: String) {

    import RipeRecord.ipToBigInt
    import scala.util.Try

    val range: IpRange = typ match {
      case "ipv4" => Try {
        val from = ipToBigInt(start)
        val until = from + value.toLong
        (from, until)
      }.getOrElse(RipeRecord.emptyRange)
      case _ => RipeRecord.emptyRange
    }
  }

  object RipeRecord {
    private val base: BigInt = BigInt(256)
    val emptyRange: IpRange = (0, 0)

    def shiftAddress: Array[Byte] => Array[Int] = _.map(b => if (b < 0) b + 256 else b)

    import java.net.InetAddress
    def ipToBigInt(ip: String): BigInt = {
      val zero = (0, BigInt(0))
      val (_, address) = shiftAddress(InetAddress.getByName(ip).getAddress).foldRight(zero) {
        case (bitValue, (bitIndex, acc)) => (bitIndex + 1, acc + (bitValue * base.pow(bitIndex)))
      }
      address
    }
  }
  ```

* Let's get back to `FtpRegistryLoader`, create trait `RegistryLoader` and extends `FtpRegistryLoader` from this trait. Let's also delete `FtpRegistryLoader` object as we will not need it:
  ```scala
  package org.covid82.locator

  import java.util.concurrent.{ExecutorService, Executors}

  import cats.effect.{Async, ContextShift, Resource, Sync}
  import fs2.{Pipe, Stream}
  import ray.fs2.ftp.Ftp
  import ray.fs2.ftp.Ftp.connect
  import ray.fs2.ftp.settings.FtpCredentials.credentials
  import ray.fs2.ftp.settings.FtpSettings

  import scala.concurrent.{ExecutionContext => EC, ExecutionContextExecutor => ECE}

  trait RegistryLoader[F[_]] {

    protected def download(implicit ec: ECE, cs: ContextShift[F], a: Async[F]): Stream[F, String]

    private def dropEmptyLinesAndComments: Pipe[F, String, String] = _.filter(_.trim.nonEmpty).filter(!_.startsWith("#"))

    private def dropHeader: Pipe[F, String, String] = _.drop(1)

    private def splitAndDropSummary: Pipe[F, String, List[String]] = _
      .map(s => s.split('|').toList)
      .filter(s => s(1) != "*")

    private def executionContext(
      implicit F: Sync[F]
    ): Resource[F, (ExecutorService, ECE)] = Resource.make(F.delay {
      val ec: ExecutorService = Executors.newSingleThreadExecutor()
      val ece: ECE = EC.fromExecutor(ec)
      (ec, ece)
    }) { case (service, _) => F.delay(service.shutdown()) }

    private def createRows: Pipe[F, List[String], RipeRecord] = _.collect {
      case registry :: cc :: typ :: start :: value :: date :: status :: extensions =>
        RipeRecord(registry, cc, typ, start, value, date, status, extensions.fold("")(_ + "|" + _))
    }

    def loadRows(implicit async: Async[F], cs: ContextShift[F]): Stream[F, RipeRecord] = for {
      ec <- Stream.resource(executionContext).map { case (_, ec) => ec }
      rs <- download(ec, cs, async)
        .through(dropEmptyLinesAndComments)
        .through(dropHeader)
        .through(splitAndDropSummary)
        .through(createRows)
        .filter(r => Set("ipv4" /*, "ipv6"*/).contains(r.typ))
    } yield rs
  }

  object RegistryLoader {
    def apply[F[_]](config: FtpConfig): RegistryLoader[F] = new FtpRegistryLoader[F](config)
  }

  case class FtpConfig(
    path: String,
    host: String,
    port: Int,
    user: String,
    pass: String
  )

  class FtpRegistryLoader[F[_]](config: FtpConfig) extends RegistryLoader[F] {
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

* Let's integrate the downloader into out http service. Let's create `RipeService`:
  ```scala
  package org.covid82.locator

  import cats.effect.{ContextShift, Effect, Timer}
  import fs2.Stream

  class RipeService[F[_] : Effect : ContextShift : Timer](ftpConfig: FtpConfig) {
    val ripe: RegistryLoader[F] = RegistryLoader[F](ftpConfig)

    def load: Stream[F, IpRegistry] =
      ripe.loadRows.fold(List.empty[IpRecord]) {
        case (acc, record) => (record.range, record.cc) :: acc
      }.map(_.sorted.toVector)
  }

  object RipeService {
    def apply[F[_] : Effect : ContextShift : Timer](config: FtpConfig) = new RipeService[F](config)
  }
  ```

* Now we can update `AppServer`:
  ```scala
  package org.covid82.locator

  import cats.effect.{ConcurrentEffect, ContextShift, Sync, Timer}
  import fs2.Stream
  import org.http4s.server.blaze.BlazeServerBuilder
  import org.http4s.implicits._

  object AppServer {
    def stream[F[_] : ConcurrentEffect : ContextShift : Timer](ftpConfig: FtpConfig): Stream[F, Nothing] = {
      for {
        registry <- RipeService[F](ftpConfig).load
        _ <- Stream.eval_(implicitly[Sync[F]].delay(registry.take(10).foreach(println)))
        exitCode <- BlazeServerBuilder[F]
          .bindHttp(8080, "0.0.0.0")
          .withHttpApp(AppRoutes.monitoringRoutes[F].orNotFound)
          .serve
      } yield exitCode
    }.drain
  }
  ```

* Let's update `Main` to pass `FtpConfig` instance to `AppServer`:
  ```scala
  package org.covid82.locator

  import cats.effect.{ExitCode, IO, IOApp}
  import cats.syntax.functor._

  object Main extends IOApp {
    val ftpConfig: FtpConfig = FtpConfig(
      path = "/pub/stats/ripencc/delegated-ripencc-latest",
      host = "ftp.ripe.net", port = 21,
      user = "anonymous", pass = ""
    )

    override def run(args: List[String]): IO[ExitCode] = AppServer
      .stream[IO](ftpConfig)
      .compile
      .drain
      .as(ExitCode.Success)
  }
  ```

* Let's start the service and make sure that it prints out the first ten RIPE records on start;

* Add the newly created files to the repo, commit and push the changes:
  ```
  cd $WORKSPACE_DIR/locator
  git add .
  git commit -m "LOCATOR-2: Implemented initial version of RIPE inegration with the service"
  git push --set-upstream origin LOCATOR-2
  ```

* Go to https://github.com/covid82/locator, create pull request and merge the changes to master;

# What's Next?

[Locator-Service:-Script-3](https://github.com/covid82/notes/wiki/Locator-Service:-Script-3)