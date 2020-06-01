In this episode we:
* extend the service so that we could refresh IP registry mapping;

# Script 5

* Export workspace directory path:
  ```
  export WORKSPACE_DIR=$HOME/dev/workspaces
  ```

* Switch to master branch, pull changes and create a new git branch LOCATOR-5 from master;

## RipeService

Let's slightly refactor `RipeService`...

* Let's move function `find` from companion object to class and remove `F[_]` from function definition as we already have such definition of class level. The function should look like this:
  ```scala
  def find(ip: String)(registry: IpRegistry): Option[String] = {
    import cats.instances.bigInt._
    binarySearch(registry)(RipeRecord.ipToBigInt(ip))
  }
  ```

* Now what we want to do is to change the argument of function `find` from `` to `` and do the correcponding changes in function implementation:
  ```scala
  import fs2.concurrent.SignallingRef
  import cats.syntax.functor._
  import cats.instances.bigInt._
  def find(ip: String)(registryRef: SignallingRef[F, Option[IpRegistry]]): F[Option[String]] = registryRef.get.map {
    case None => Option.empty[String]
    case Some(registry) => binarySearch(registry)(RipeRecord.ipToBigInt(ip))
  }
  ```

* Now let's reimplement method `load` so that it updated `registryRef`:
  ```scala
  import cats.syntax.apply._
  import cats.syntax.functor._
  def load(registryRef: SignallingRef[F, Option[IpRegistry]]): F[Int] = {
    for {
      records <- RegistryDownloader[F](ripeConfig).loadRows.fold(List.empty[IpRecord]) {
        case (acc, record) => (record.range, record.cc) :: acc
      }
      _ <- Stream.eval(registryRef.set(Option(records.sorted.toVector)))
    } yield ()
  }.compile.drain *> registryRef.get.map {
    case None => 0
    case Some(registry) => registry.size
  }
  ```

* Now we have two functions and both depend on `registryRef` so let's make it class level field. After we apply this change to `RipeService` and slightly organize imports the class should look like this:
  ```scala
  package org.covid82.locator

  import cats.effect.{ContextShift, Effect, Timer}
  import fs2.Stream
  import cats.syntax.apply._
  import fs2.concurrent.SignallingRef
  import cats.syntax.functor._
  import cats.instances.bigInt._

  class RipeService[F[_] : Effect : ContextShift : Timer](
    ripeConfig: RipeConfig,
    registryRef: SignallingRef[F, Option[IpRegistry]]) {

    val ripe: RegistryDownloader[F] = RegistryDownloader[F](ripeConfig)

    def load: F[Int] = {
      for {
        records <- RegistryDownloader[F](ripeConfig).loadRows.fold(List.empty[IpRecord]) {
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

  object RipeService {
    def apply[F[_] : Effect : ContextShift : Timer](config: RipeConfig) = new RipeService[F](config)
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