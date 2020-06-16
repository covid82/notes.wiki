In this episode we:
* extend the service so that we could refresh IP registry mapping;

# Script 5

* Export workspace directory path:
  ```bash
  export WORKSPACE_DIR=$HOME/dev/workspaces
  ```

* Switch to master branch, pull changes and create a new git branch LOCATOR-5 from master;

## RipeService

Let's slightly refactor `RipeService`...

* Let's move function `find` from `RipeService` and change the argument of function `find` from `IpRegistry` to `SignallingRef[F, Option[IpRegistry]]` and do the correcponding changes in function implementation:
  ```scala
  import fs2.concurrent.SignallingRef
  import cats.syntax.functor._
  import cats.instances.bigInt._
  def find(ip: String)(registryRef: SignallingRef[F, Option[IpRegistry]]): F[Option[String]] = registryRef.get.map {
    case None => Option.empty[String]
    case Some(registry) => binarySearch(registry)(RipeRecord.ipToBigInt(ip))
  }
  ```

* Now let's reimplement method `read` so that it updated `registryRef`:
  ```scala
  import cats.syntax.apply._
  import cats.syntax.functor._
  def read(registryRef: SignallingRef[F, Option[IpRegistry]]): F[Int] = {
    for {
      records <- RegistryReader[F](config).readRows.fold(List.empty[IpRecord]) {
        case (acc, record) => (record.range, record.cc) :: acc
      }
      _ <- Stream.eval(registryRef.set(Option(records.sorted.toVector)))
    } yield ()
  }.compile.drain *> registryRef.get.map {
    case None => 0
    case Some(registry) => registry.size
  }
  ```

* Now we have two functions and both depend on `registryRef` so let's make it class level field (and also let's make RipeService a case class in which case we may remove companion object). After we apply this change to `RipeService` and slightly organize imports the class should look like this:
  ```scala
  package org.covid82.locator

  import cats.effect.{ContextShift, Effect, Timer}
  import fs2.Stream
  import cats.syntax.apply._
  import fs2.concurrent.SignallingRef
  import cats.syntax.functor._
  import cats.instances.bigInt._

  case class RipeService[F[_] : Effect : ContextShift : Timer](
    config: FtpConfig,
    registryRef: SignallingRef[F, Option[IpRegistry]]) {

    def read: F[Int] = {
      for {
        records <- RegistryReader[F](config).readRows.fold(List.empty[IpRecord]) {
          case (acc, record) => (record.range, record.cc) :: acc
        }
        _ <- Stream.eval(registryRef.set(Option(records.sorted.toVector)))
      } yield ()
    }.compile.drain *> registryRef.get.map {
      case None => 0
      case Some(registry) => registry.size
    }

    def find(ip: String): F[Option[String]] = registryRef.get.map {
      case None => Option.empty[String]
      case Some(registry) => binarySearch(registry)(RipeRecord.ipToBigInt(ip))
    }
  }
  ```

* Let's go to `AppRoutes` and update function `apiRoutes` a bit. We need to do the following changes:
  * replace argument `registry: IpRegistry` with `ripeService: RipeService[F]`;
  * replace `RipeService.find(ip)(registry)` with `ripeService.find(ip)`;
  * replace pattern matching with flatMap for which we need to import `cats.syntax.flatMap._`;

  After we have applied the changes the class should look like this:
  ```scala
    def apiRoutes[F[_] : Effect : ContextShift : Timer](ripeService: RipeService[F])(implicit
      entryPoint: EntryPoint[F]
    ): HttpRoutes[F] = {
      val dsl = new Http4sDsl[F] {}
      import dsl._
      import org.http4s.circe.CirceEntityEncoder._
      import io.circe.generic.auto._
      import cats.syntax.apply._
      import cats.syntax.flatMap._
      HttpRoutes.of[F] {
        case GET -> Root / "api" / "locate" / InetAddressVar(ip) => entryPoint.root("locate").use { span =>
          ripeService.find(ip).flatMap {
            case Some(country) =>
              span.put("ip" -> ip, "country" -> country) *> Ok(Location(ip, country))
            case None =>
              span.put("ip" -> ip) *> NotFound("Not Found")
          }
        }
      }
    }
  ```

* Now we have everything to implement `read` endpoint:
  ```scala
      case POST -> Root / "api" / "load" => entryPoint.root("load").use { span =>
        ripeService.read.flatMap { size =>
          span.put("registrySize" -> size) *> Ok(s"Loaded $size records")
        }
      }
  ```

* While we are in `AppRoutes` let's modify `monitoringRoutes`. In order to do that we need to apply the following changes:
  * replace both `Defer` and `Applicative` evidences with `Sync`;
  * add argument `ripeService: SignallingRef[F, Option[IpRegistry]]`;
  * replace `Ok("The application is running")` with a piece of code that checks if `registry` has been initialized or not;

  Here is what the code should look like:
  ```scala
    import cats.effect.Sync
    import cats.syntax.flatMap._

    def monitoringRoutes[F[_] : Sync](ripeService: RipeService[F]): HttpRoutes[F] = {
      val dsl = new Http4sDsl[F] {}
      import dsl._
      HttpRoutes.of[F] {
        case GET -> Root / "health" =>
          ripeService.registryRef.get.flatMap {
            case None => ServiceUnavailable()
            case Some(registry) => Ok(s"Registry size: ${registry.size}")
          }
      }
    }
  ```

* Let's quickly add tracing to `staticFileRoute`:
  ```scala
  def staticFilesRoute[F[_] : Sync : Monad : ContextShift](blocker: Blocker)(implicit
    entryPoint: EntryPoint[F]
  ): HttpRoutes[F] = {
    val dsl = new Http4sDsl[F] {}
    import dsl._
    HttpRoutes.of[F] {
      case request @ GET -> Root / "api" / "locate" => entryPoint.root("index").use { _ =>
        StaticFile.fromResource("index.html", blocker, Some(request))
          .map(_.putHeaders(Header("Content-Type", "text/html; charset=UTF-8")))
          .getOrElseF(NotFound("Not Found"))
      }
    }
  }
  ```


* Now let's open `AppServer` and fix it. We need to do the following steps:
  * add argument `registryRef: SignallingRef[F, Option[IpRegistry]]`;
  * create a `RipeService` instance in the for comprehention `ripeService <- Stream(RipeService[F](config, registryRef))`;
  * replace `registry <- RipeService[F](config).read` with code that initiates registry read `_ <- Stream.eval(ripeService.read.start)` (we need to import `cats.effect.syntax.concurrent._` for `start` syntax);
  * feed `ripeService` into `monitoringRoutes` and `apiRoutes`;

  After the changes the code look like this:
  ```scala
    import fs2.concurrent.SignallingRef
    import cats.effect.syntax.concurrent._

    def stream[F[_] : ConcurrentEffect : ContextShift : Timer](
      config: FtpConfig,
      registryRef: SignallingRef[F, Option[IpRegistry]]
    )(implicit
      blocker: Blocker,
      entryPoint: EntryPoint[F]
    ): Stream[F, Nothing] = {
      for {
        ripeService <- Stream(RipeService[F](config, registryRef))
        _ <- Stream.eval(ripeService.read.start)
        routes = monitoringRoutes[F](ripeService) <+>
          staticFilesRoute(blocker) <+>
          apiRoutes[F](ripeService)
        exitCode <- BlazeServerBuilder[F]
          .bindHttp(8080, "0.0.0.0")
          .withHttpApp(routes.orNotFound)
          .serve
      } yield exitCode
    }.drain
  ```

* Now let's update `Main` object:
  ```scala
  import fs2.concurrent.SignallingRef

  override def run(args: List[String]): IO[ExitCode] =
    Blocker[IO].use { implicit blocker =>
      entryPoint[IO].use { implicit entryPoint =>
        SignallingRef[IO, Option[IpRegistry]](Option.empty).flatMap { registryRef =>
          AppServer
            .stream[IO](config, registryRef)
            .compile
            .drain
            .as(ExitCode.Success)
        }
      }
    }
  ```

* And finally let's pull `RegistryReader` instance out from `RipeService` by replacing `config: FtpConfig` with `registryReader: RegistryReader[F]`:
  in `RipeService`:
  ```scala
  package org.covid82.locator

  import cats.effect.{ContextShift, Effect, Timer}
  import fs2.Stream
  import cats.syntax.apply._
  import fs2.concurrent.SignallingRef
  import cats.syntax.functor._
  import cats.instances.bigInt._

  case class RipeService[F[_] : Effect : ContextShift : Timer](
    registryReader: RegistryReader[F],
    registryRef: SignallingRef[F, Option[IpRegistry]]) {

    def read: F[Int] = {
      for {
        records <- registryReader.readRows.fold(List.empty[IpRecord]) {
          case (acc, record) => (record.range, record.cc) :: acc
        }
        _ <- Stream.eval(registryRef.set(Option(records.sorted.toVector)))
      } yield ()
    }.compile.drain *> registryRef.get.map {
      case None => 0
      case Some(registry) => registry.size
    }

    def find(ip: String): F[Option[String]] = registryRef.get.map {
      case None => Option.empty[String]
      case Some(registry) => binarySearch(registry)(RipeRecord.ipToBigInt(ip))
    }
  }
  ```
  ... then `AppServer`:
  ```scala
  package org.covid82.locator

  import cats.effect.{Blocker, ConcurrentEffect, ContextShift, Timer}
  import fs2.Stream
  import org.http4s.server.blaze.BlazeServerBuilder
  import org.http4s.implicits._
  import cats.syntax.semigroupk._
  import AppRoutes._
  import natchez.EntryPoint
  import fs2.concurrent.SignallingRef
  import cats.effect.syntax.concurrent._

  object AppServer {

    def stream[F[_] : ConcurrentEffect : ContextShift : Timer](
      registryReader: RegistryReader[F],
      registryRef: SignallingRef[F, Option[IpRegistry]]
    )(implicit
      blocker: Blocker,
      entryPoint: EntryPoint[F]
    ): Stream[F, Nothing] = {
      for {
        ripeService <- Stream(RipeService[F](registryReader, registryRef))
        _ <- Stream.eval(ripeService.read.start)
        routes = monitoringRoutes[F](ripeService) <+>
          staticFilesRoute(blocker) <+>
          apiRoutes[F](ripeService)
        exitCode <- BlazeServerBuilder[F]
          .bindHttp(8080, "0.0.0.0")
          .withHttpApp(routes.orNotFound)
          .serve
      } yield exitCode
    }.drain
  }
  ```
  ... rename function `apply` to `ftp` in `RegistryReader` companion object:
  ```scala
  object RegistryReader {
    def ftp[F[_]](config: FtpConfig): RegistryReader[F] = new FtpRegistryReader[F](config)
  }
  ```
  ... and use it in `Main` object:
  ```scala
  package org.covid82.locator

  import cats.effect.{Blocker, ExitCode, IO, IOApp}
  import cats.syntax.functor._
  import cats.effect.{Sync, Resource}
  import natchez.EntryPoint
  import natchez.jaeger.Jaeger
  import io.jaegertracing.Configuration.{SamplerConfiguration,ReporterConfiguration}
  import fs2.concurrent.SignallingRef

  object Main extends IOApp {

    val config: FtpConfig = FtpConfig(
      path = "/pub/stats/ripencc/delegated-ripencc-latest",
      host = "ftp.ripe.net", port = 21,
      user = "anonymous", pass = ""
    )

    def entryPoint[F[_] : Sync]: Resource[F, EntryPoint[F]] = Jaeger.entryPoint[F]("locator") { conf =>
      Sync[F].delay(conf
        .withSampler(SamplerConfiguration.fromEnv())
        .withReporter(ReporterConfiguration.fromEnv())
        .getTracer
      )
    }

    override def run(args: List[String]): IO[ExitCode] =
      Blocker[IO].use { implicit blocker =>
        entryPoint[IO].use { implicit entryPoint =>
          SignallingRef[IO, Option[IpRegistry]](Option.empty).flatMap { registryRef =>
            AppServer
              .stream[IO](RegistryReader.ftp[IO](config), registryRef)
              .compile
              .drain
              .as(ExitCode.Success)
          }
        }
      }
  }
  ```

* Before we commit the changes let's do a bit of refactoring. Let's extract classes `FtpConfig` and `FtpRegistryReader` from `RegistryReader` into a separate file `FtpRegistryReader`. Then let's modify both classes - `RegistryReader` and `FtpRegistryReader`. We need to change signature of `RegistryReader.read` so that it returned `Stream[F, RipeRecord]` rather than `Stream[F, String]`. In order to do that we also need to move functions `dropEmptyLinesAndComments`, `dropHeader`, `splitAndDropSummary` and `createRows`:
  `RegistryReader`:
  ```scala
  package org.covid82.locator

  import java.util.concurrent.{ExecutorService, Executors}

  import cats.effect.{Async, ContextShift, Resource, Sync}
  import fs2.Stream

  import scala.concurrent.{ExecutionContext => EC, ExecutionContextExecutor => ECE}

  trait RegistryReader[F[_]] {

    protected def read(implicit ec: ECE, cs: ContextShift[F], a: Async[F]): Stream[F, RipeRecord]

    private def executionContext(implicit F: Sync[F]): Resource[F, (ExecutorService, ECE)] =
      Resource.make(F.delay {
        val ec: ExecutorService = Executors.newSingleThreadExecutor()
        val ece: ECE = EC.fromExecutor(ec)
        (ec, ece)
      }) { case (service, _) => F.delay(service.shutdown()) }

    def readRows(implicit async: Async[F], cs: ContextShift[F]): Stream[F, RipeRecord] = for {
      ec <- Stream.resource(executionContext).map { case (_, ec) => ec }
      rs <- read(ec, cs, async)
        .filter(r => Set("ipv4" /*, "ipv6"*/).contains(r.typ))
    } yield rs
  }

  object RegistryReader {
    def ftp[F[_]](config: FtpConfig): RegistryReader[F] = new FtpRegistryReader[F](config)
  }
  ```
  `FtpRegistryReader`:
  ```scala
  package org.covid82.locator

  import cats.effect.{Async, ContextShift}
  import fs2.{Pipe, Stream}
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

  class FtpRegistryReader[F[_]](config: FtpConfig) extends RegistryReader[F] {

    private def dropEmptyLinesAndComments: Pipe[F, String, String] = _.filter(_.trim.nonEmpty).filter(!_.startsWith("#"))

    private def dropHeader: Pipe[F, String, String] = _.drop(1)

    private def splitAndDropSummary: Pipe[F, String, List[String]] = _
      .map(s => s.split('|').toList)
      .filter(s => s(1) != "*")

    private def createRows: Pipe[F, List[String], RipeRecord] = _.collect {
      case registry :: cc :: typ :: start :: value :: date :: status :: extensions =>
        RipeRecord(registry, cc, typ, start, value, date, status, extensions.fold("")(_ + "|" + _))
    }

    protected def read(implicit ec: ECE, cs: ContextShift[F], as: Async[F]): Stream[F, RipeRecord] = {
      val credential = credentials(config.user, config.pass)
      val settings = FtpSettings(config.host, config.port, credential)
      for {
        client <- Stream.resource(connect[F](settings))
        stream <- Ftp.readFile[F](config.path)(client)
          .through(fs2.text.utf8Decode)
          .through(fs2.text.lines)
          .through(dropEmptyLinesAndComments)
          .through(dropHeader)
          .through(splitAndDropSummary)
          .through(createRows)
      } yield stream
    }
  }
  ```

* Add the newly created files to the repo, commit and push the changes:
  ```bash
  cd $WORKSPACE_DIR/locator
  git add .
  git commit -m "LOCATOR-5: Implemented reload functionality"
  git push --set-upstream origin LOCATOR-5
  ```

* Go to https://github.com/covid82/locator, create pull request and merge the changes to master;
