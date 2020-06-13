In this episode we:
* extend the service so that it was able to load IP registry mapping from a database;

# Script 7

* Export workspace directory path:
  ```bash
  export WORKSPACE_DIR=$HOME/dev/workspaces
  ```

* Switch to master branch, pull changes and create a new git branch LOCATOR-7 from master;

* Now we are ready to implement database loader;

* Let's add doobie dependency to `build.sbt`:
  ```
  val DoobieVersion = "0.8.6"

    libraryDependencies ++= Seq(
      // ...
      "org.tpolecat"           %% "doobie-core"         % DoobieVersion,
      "org.tpolecat"           %% "doobie-postgres"     % DoobieVersion
      // ...
  ```

* Let's create initial version of class `DbRegistryLoader`:
  ```scala
  package org.covid82.locator

  import fs2.Stream
  import cats.effect.{Async, Blocker, ContextShift}
  import doobie.implicits._
  import doobie.util.{ExecutionContexts, fragment}
  import doobie.util.transactor.Transactor
  import doobie.util.transactor.Transactor.Aux

  import scala.concurrent.duration.FiniteDuration
  import scala.concurrent.{ExecutionContextExecutor => ECE}

  case class DbConfig(
    url: String,
    driver: String,
    user: String,
    pass: String,
    delay: FiniteDuration
  )

  class DbRegistryLoader[F[_]](config: DbConfig) extends RegistryLoader[F] {

    val selectQueryFragment: fragment.Fragment =
      sql"SELECT registry, cc, typ, start, value, date, status, extensions FROM row"

    private def xa(implicit as: Async[F], cs: ContextShift[F]): Aux[F, Unit] = Transactor.fromDriverManager[F](
      url = config.url,
      driver = config.driver,
      user = config.user,
      pass = config.pass,
      blocker = Blocker.liftExecutionContext(ExecutionContexts.synchronous)
    )

    override protected def load(
      implicit ec: ECE, cs: ContextShift[F], as: Async[F]
    ): Stream[F, RipeRecord] =
      selectQueryFragment
        .query[RipeRecord]
        .stream
        .transact[F](xa)
  }
  ```

* Now let's add `db` function to `RegistryLoader`:
  ```scala
  object RegistryLoader {
    def ftp[F[_]](config: FtpConfig): RegistryLoader[F] =
      new FtpRegistryLoader[F](config)

    def db[F[_] : Async : ContextShift](config: DbConfig): RegistryLoader[F] =
      new DbRegistryLoader[F](config)
  }
  ```

* Finally, let's use database implementation in `Main`:
  ```scala
  import scala.concurrent.duration._

  val config: DbConfig = DbConfig(
    url    = sys.env.getOrElse("DB_SERVICE", "jdbc:postgresql://localhost:5432/registry?protocolVersion=3&stringtype=unspecified&socketTimeout=300&tcpKeepAlive=true"),
    driver = sys.env.getOrElse("DB_DRIVER", "org.postgresql.Driver"),
    user   = sys.env.getOrElse("DB_USER", "postgres"),
    pass   = sys.env.getOrElse("DB_PASS", "postgres"),
    delay  = Try(Duration(sys.env.getOrElse("LOAD_FREQUENCY", "5minutes")))
      .map(duration => FiniteDuration(duration.length, duration.unit))
      .getOrElse(1.day)
  )

  override def run(args: List[String]): IO[ExitCode] =
    Blocker[IO].use { implicit blocker =>
      entryPoint[IO].use { implicit entryPoint =>
        SignallingRef[IO, Option[IpRegistry]](Option.empty).flatMap { registryRef =>
          AppServer
            .stream[IO](RegistryLoader.db[IO](config), registryRef)
            .compile
            .drain
            .as(ExitCode.Success)
        }
      }
    }
  ```

* Let's update `values.yaml`:
  > Note that you should replace ??? with the output of the following command: ` kubectl get secret --namespace postgres-db persistence-postgresql -o jsonpath="{.data.postgresql-password}" | base64 --decode && echo ""`
  ```yaml
  DB_SERVICE:     "jdbc:postgresql://postgres-db-postgresql.persistence.svc.cluster.local:5432/registry?protocolVersion=3&stringtype=unspecified&socketTimeout=300&tcpKeepAlive=true"
  DB_DRIVER:      "org.postgresql.Driver"
  DB_USER:        "postgres"
  DB_PASS:         ???
  LOAD_FREQUENCY: "5minutes"
  ```

* Run `Postgres` in `docker`:
  ```
  docker run --name postgres -e POSTGRES_PASSWORD=postgres -p 5432:5432 -d postgres
  ```

* Start the service locally and make sure the service works http://localhost:8080/api/locate;

* Add the newly created files to the repo, commit and push the changes:
  ```bash
  cd $WORKSPACE_DIR/locator
  git add .
  git commit -m "LOCATOR-7: Implemented load from database functionality"
  git push --set-upstream origin LOCATOR-7
  ```

* Go to https://github.com/covid82/locator, create pull request and merge the changes to master;
