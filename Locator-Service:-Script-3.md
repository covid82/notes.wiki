# Script 3
... where we extend the service to start serving requests providing country code by IP address!

* Export work space directory path:
  ```
  export WORKSPACE_DIR=$HOME/dev/workspaces
  ```

* Switch to master branch, pull changes and create a new git branch LOCATOR-3 from master;

* Now we would like to modify our app so that it could lookup country codes by IP addresses. Let's start with implementing a binary search function to locator package object:
  ```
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

* Now let add function `find` to `RipeService` and use our `binarySearch`:
  ```
  def find(ip: String)(registry: IpRegistry): Stream[F, Option[String]] = {
    import cats.instances.bigInt._
    Stream(binarySearch(registry)(RipeRecord.ipToBigInt(ip)))
  }
  ```

* Let's add `apiRoutes` function to `AppRoutes`:
  ```scala
  def apiRoutes[F[_] : Effect : ContextShift : Timer](ripeService: RipeService[F], registry: IpRegistry): HttpRoutes[F] = {
    val dsl = new Http4sDsl[F] {}
    import dsl._
    import cats.syntax.applicative._
    HttpRoutes.of[F] {
      case GET -> Root / "api" / "locate" / ip => Ok(ripeService.find(ip)(registry).evalMap {
        case Some(country) => s"IP [$ip] belongs to country [$country]".pure[F]
        case None => "IP not found".pure[F]
      })
    }
  }
  ```

* Now we can use the new route in `AppServer`:
  ```scala
  package org.covid82.locator

  import cats.effect.{ConcurrentEffect, ContextShift, Sync, Timer}
  import fs2.Stream
  import org.http4s.server.blaze.BlazeServerBuilder
  import org.http4s.implicits._
  import cats.syntax.semigroupk._
  import AppRoutes._

  object AppServer {
    def stream[F[_] : ConcurrentEffect : ContextShift : Timer](ripeConfig: RipeConfig): Stream[F, Nothing] = {
      for {
        ripeService <- Stream[F, RipeService[F]](RipeService[F](ripeConfig))
        registry <- ripeService.load
        routes = monitoringRoutes[F] <+> apiRoutes[F](ripeService, registry)
        exitCode <- BlazeServerBuilder[F]
          .bindHttp(8080, "0.0.0.0")
          .withHttpApp(routes.orNotFound)
          .serve
      } yield exitCode
    }.drain
  }
  ```