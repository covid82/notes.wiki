In this episode we:
* extend the service so that it starts serving country lookup requests;
* see how to handle static files;
* change `plain/text` responses to `application/json`;

# Script 3

* Export workspace directory path:
  ```
  export WORKSPACE_DIR=$HOME/dev/workspaces
  ```

* Switch to master branch, pull changes and create a new git branch LOCATOR-3 from master;

* Now we would like to modify our app so that it could lookup country codes by IP addresses. Let's start with implementing a binary search function to locator package object:
  ```scala
  import cats.Order

  def binarySearch[A, B](xs: IndexedSeq[((A, A), B)])(x: A)(implicit order: Order[A]): Option[B] = {
    import cats.syntax.order._
    @scala.annotation.tailrec
    def search(l: Int, r: Int): Option[B] = if (l == r) Option.empty else {
      val m = (l + r) / 2
      xs(m) match {
        case ((ll, _), _) if x < ll => search(l, m)
        case ((_, rr), _) if rr <= x => search(m + 1, r)
        case (_, b) => Option(b)
      }
    }
    search(0, xs.length)
  }
  ```

* Now let add function `find` to `RipeService` class and use our `binarySearch`:
  ```scala
  def find(ip: String)(registry: IpRegistry): Option[String] = {
    import cats.instances.bigInt._
    binarySearch(registry)(RipeRecord.ipToBigInt(ip))
  }
  ```

* Let's add `apiRoutes` function to `AppRoutes`:
  ```scala
    import cats.effect.{Effect, ContextShift, Timer}

    def apiRoutes[F[_] : Effect : ContextShift : Timer](
      ripeService: RipeService[F], registry: IpRegistry
    ): HttpRoutes[F] = {
      val dsl = new Http4sDsl[F] {}
      import dsl._
      HttpRoutes.of[F] {
        case GET -> Root / "api" / "locate" / ip => ripeService.find(ip)(registry) match {
          case Some(country) => Ok(s"IP [$ip] belongs to country [$country]")
          case None => Ok("IP not found")
        }
      }
    }
  ```

* Now we can use the new route in `AppServer`:
  ```scala
  package org.covid82.locator

  import cats.effect.{ConcurrentEffect, ContextShift, Timer}
  import fs2.Stream
  import org.http4s.server.blaze.BlazeServerBuilder
  import org.http4s.implicits._
  import cats.syntax.semigroupk._
  import AppRoutes._
  import cats.Applicative

  object AppServer {
    def stream[F[_] : ConcurrentEffect : ContextShift : Timer](ftpConfig: FtpConfig): Stream[F, Nothing] = {
      for {
        ripeService <- Stream.eval(Applicative[F].pure(RipeService[F](ftpConfig)))
        registry <- RipeService[F](ftpConfig).load
        routes = monitoringRoutes[F] <+> apiRoutes[F](ripeService, registry)
        exitCode <- BlazeServerBuilder[F]
          .bindHttp(8080, "0.0.0.0")
          .withHttpApp(routes.orNotFound)
          .serve
      } yield exitCode
    }.drain
  }
  ```

* Now we can start the app and see that the service reallyworks http://localhost:8080/api/locate/109.41.0.201

## Static Files

* It would be more convenient if we were not obliged to provide IP address manually. Let's implement another route that would identify your public IP and after that redirected you to '/api/locate/{ip}' route. Let's start by creating a static file `index.html` in 'src/main/resources' dir:
  ```html
  <html lang="javascript"><head><script type="application/javascript">
    function locate(json) {
      window.location.href=''.concat('/api/locate/', json.ip)
    }
  </script>
  <script type="application/javascript" src="https://api.ipify.org?format=jsonp&callback=locate"></script>
  <title>Locator</title>
  </head><body></body>
  ```

* Let's add `staticFilesRoute` to `AppRoutes` object:
  ```scala
  import cats.Monad
  import cats.effect.{Blocker, Sync}
  import org.http4s.{StaticFile, Header}

  def staticFilesRoute[F[_] : Sync : Monad : ContextShift](blocker: Blocker): HttpRoutes[F] = {
    val dsl = new Http4sDsl[F] {}
    import dsl._
    HttpRoutes.of[F] {
      case request @ GET -> Root / "api" / "locate" =>
        StaticFile.fromResource("index.html", blocker, Some(request))
          .map(_.putHeaders(Header("Content-Type", "text/html; charset=UTF-8")))
          .getOrElseF(NotFound("Not Found"))
    }
  }
  ```

* Let's add the newly defined route to `AppServer`:
  ```scala
  package org.covid82.locator

  import cats.effect.{Blocker, ConcurrentEffect, ContextShift, Timer}
  import fs2.Stream
  import org.http4s.server.blaze.BlazeServerBuilder
  import org.http4s.implicits._
  import cats.syntax.semigroupk._
  import AppRoutes._
  import cats.Applicative

  object AppServer {
    def stream[F[_] : ConcurrentEffect : ContextShift : Timer](ftpConfig: FtpConfig, blocker: Blocker): Stream[F, Nothing] = {
      for {
        ripeService <- Stream.eval(Applicative[F].pure(RipeService[F](ftpConfig)))
        registry <- RipeService[F](ftpConfig).load
        routes = monitoringRoutes[F] <+> staticFilesRoute(blocker) <+> apiRoutes[F](ripeService, registry)
        exitCode <- BlazeServerBuilder[F]
          .bindHttp(8080, "0.0.0.0")
          .withHttpApp(routes.orNotFound)
          .serve
      } yield exitCode
    }.drain
  }
  ```

* And finally we need to change `Main` as the signature of function `stream` now requires a `Blocker`:
  ```scala
  package org.covid82.locator

  import cats.effect.{Blocker, ExitCode, IO, IOApp}
  import cats.syntax.functor._

  object Main extends IOApp {
    val ftpConfig: FtpConfig = FtpConfig(
      path = "/pub/stats/ripencc/delegated-ripencc-latest",
      host = "ftp.ripe.net", port = 21,
      user = "anonymous", pass = ""
    )

    override def run(args: List[String]): IO[ExitCode] = Blocker[IO].use { blocker =>
      AppServer
        .stream[IO](ftpConfig, blocker)
        .compile
        .drain
        .as(ExitCode.Success)
    }
  }
  ```

* Let's run the service to make sure that the new route works as expected http://localhost:8080/api/locate

## JSON Handling

* Let's change the service so that it returned json messages rather than plain text. Let's start by adding a new case class `Location` to the package object:
  ```scala
  case class Location(ip: String, countryCode: String)
  ```

* Let's change `apiRoutes` from `AppRoutes` slightly:
  ```scala
  def apiRoutes[F[_] : Effect : ContextShift : Timer](
    ripeService: RipeService[F], registry: IpRegistry
  ): HttpRoutes[F] = {
    val dsl = new Http4sDsl[F] {}
    import dsl._
    import org.http4s.circe.CirceEntityEncoder._
    import io.circe.generic.auto._
    HttpRoutes.of[F] {
      case GET -> Root / "api" / "locate" / ip => ripeService.find(ip)(registry) match {
        case Some(country) => Ok(Location(ip, country))
        case None => NotFound("Not Found")
      }
    }
  }
  ```

* Let's restart the service and test if it works:
  * http://localhost:8080/api/locate/109.41.0.201 should return `{"ip":"109.41.0.201","countryCode":"DE"}`; 
  * http://localhost:8080/api/locate/0.0.0.0 should return `404`;

* Let's try this one http://localhost:8080/api/locate/xxx it gives `500` which is a server error. It's not nice.

## Path Extractors

* Let's fix it by implementing an extractor for parameter `ip`:
  ```scala
  import scala.util.Try
  import java.net.InetAddress

  object InetAddressVar {
    def unapply(str: String): Option[String] = if (str.isEmpty) None else {
      Try(InetAddress.getByName(str)).map(_ => str).toOption
    }
  }
  ```

* And use it in `AppRoutes.apiRoutes`:
  ```scala
  def apiRoutes[F[_] : Effect : ContextShift : Timer](
    ripeService: RipeService[F], registry: IpRegistry
  ): HttpRoutes[F] = {
    val dsl = new Http4sDsl[F] {}
    import dsl._
    import org.http4s.circe.CirceEntityEncoder._
    import io.circe.generic.auto._
    HttpRoutes.of[F] {
      case GET -> Root / "api" / "locate" / InetAddressVar(ip) => ripeService.find(ip)(registry) match {
        case Some(country) => Ok(Location(ip, country))
        case None => NotFound("Not Found")
      }
    }
  }
  ```

* Let's restart the service and try again http://localhost:8080/api/locate/xxx. Now it gives us `404` Not Found.

* Add the newly created files to the repo, commit and push the changes:
  ```
  cd $WORKSPACE_DIR/locator
  git add .
  git commit -m "LOCATOR-3: Implemented apiRoute that serves country lookup requests"
  git push --set-upstream origin LOCATOR-3
  ```

* Go to https://github.com/covid82/locator, create pull request and merge the changes to master;

# What's Next?

[Locator-Service:-Script-4](https://github.com/covid82/notes/wiki/Locator-Service:-Script-4)