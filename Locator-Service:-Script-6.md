In this episode we will write IP registry into a relational database!

# Script 6:

Let's start with installing Postgres into our cluster!

## Postgres

* Login to AWS and make sure K8S cluster is running;

* Add bitnami repo Helm:
  ```bash
  helm repo add bitnami https://charts.bitnami.com/bitnami
  helm repo update
  ```

* Create namespace `postgres`:
  ```bash
  kubectl create namespace persistence
  ```

* Install Postgres:
  ```bash
  helm install bitnami/postgresql postgres-db --namespace persistence
  ```

* Install `psql`:
  ```bash
  sudo amazon-linux-extras install postgresql10 vim epel
  ```

* Verify the installation by connecting to the database:
  ```bash
  export POSTGRES_PASSWORD=$(kubectl get secret --namespace persistence postgres-db-postgresql -o jsonpath="{.data.postgresql-password}" | base64 --decode)
  nohup kubectl port-forward --namespace persistence svc/postgres-db-postgresql 5432:5432 &
  PGPASSWORD="$POSTGRES_PASSWORD" psql --host 127.0.0.1 -U postgres -d postgres -p 5432
  ```

* The previous command should open a postres repl. While in repl let's create a new database `CREATE DATABASE registry OWNER postgres;`;

* Let's connect to the newly created database by typing `\c registry`;

* Now let's quit the postgres repl `\quit`;

* Now we need to create postgres secret in `jx-staging` namespace. We will use it later:
  ```
  kubectl get secret postgres-db-postgresql -n persistence -o jsonpath="{.data.postgresql-password}" | base64 --decode >> postgres-token.txt && kubectl create secret generic postgres-token --from-file=password=./postgres-token.txt -n jx-staging && rm postgres-token.txt
  ```

## Registry Loader

Now let's switch to the workspace and implement an app that would load RIPE registry and persist it to our database!

* Go to https://github.com/new create a repo `registry-loader` and save repo URL as an env variable:
  ```bash
  export REGISTRY_LOADER_REPO_URL=<put your repo url here>
  ```

* Export workspace directory path:
  ```bash
  export WORKSPACE_DIR=$HOME/dev/workspaces
  ```

* Switch to the dir where you keep your projects:
  ```bash
  mkdir -p $WORKSPACE_DIR && cd $WORKSPACE_DIR
  ```

* Create a simple http4s project from an http4s.g8 template:
  ```bash
  sbt new http4s/http4s.g8 --name=registry-loader
  ```

* Switch dir and remove unused files:
  ```bash
  cd $WORKSPACE_DIR/registry-loader
  rm -rf src/main/scala/*
  rm -rf src/main/resources/META-INF
  rm -rf src/test/scala/*
  rm native-image-readme.md
  ```

* Create file `.gitignore`:
  ```
  .idea
  target
  ```

* Commit the code into gitub:
  ```bash
  git init
  git add .
  git commit -m "Initial commit"
  git remote add origin $REGISTRY_LOADER_REPO_URL
  git push origin master
  ```

* Open the project in Idea;

* Create a new git branch `REGISTRY-LOADER-1` from `master`;

* Create package `org.covid82.registryloader`;

* Create object `Main`:
  ```scala
  package org.covid82.registryloader

  import cats.effect.{IOApp, IO, ExitCode}

  object Main extends IOApp {
    override def run(args: List[String]): IO[ExitCode] = {
	  ???
    }
  }
  ```

* Let's create a package object;

* Let's create a bunch of types and cases classes that we created for `locator-service` in the package object:
  ```scala
  package org.covid82

  package object registryloader {
    type CountryCode = String
    type IpRange = (BigInt, BigInt)
    type IpRecord = (IpRange, CountryCode)
    type IpRegistry = IndexedSeq[IpRecord]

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
  }
  ```

* Let's import FTP library by updating `build.sbt`:
  ```
  val Fs2FtpVersion = "0.4.0"

  libraryDependencies ++= Seq(
    // ...
    "com.github.regis-leray" %% "fs2-ftp" % Fs2FtpVersion
    // ...
  ```

* Now let's copy some code from `locator`. We need `RegistryLoader` first:
  ```scala
  package org.covid82.registryloader

  import java.util.concurrent.{ExecutorService, Executors}

  import cats.effect.{Async, ContextShift, Resource, Sync}
  import fs2.Stream

  import scala.concurrent.{ExecutionContext => EC, ExecutionContextExecutor => ECE}

  trait RegistryLoader[F[_]] {

    protected def load(implicit ec: ECE, cs: ContextShift[F], a: Async[F]): Stream[F, RipeRecord]

    private def executionContext(implicit F: Sync[F]): Resource[F, (ExecutorService, ECE)] =
      Resource.make(F.delay {
        val ec: ExecutorService = Executors.newSingleThreadExecutor()
        val ece: ECE = EC.fromExecutor(ec)
        (ec, ece)
      }) { case (service, _) => F.delay(service.shutdown()) }

    def loadRows(implicit async: Async[F], cs: ContextShift[F]): Stream[F, RipeRecord] = for {
      ec <- Stream.resource(executionContext).map { case (_, ec) => ec }
      rs <- load(ec, cs, async)
        .filter(r => Set("ipv4" /*, "ipv6"*/).contains(r.typ))
    } yield rs
  }
  ```

* Now let's copy `FtpRegistryLoader`:
  ```scala
  package org.covid82.registryloader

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

  class FtpRegistryLoader[F[_]](config: FtpConfig) extends RegistryLoader[F] {

    private def dropEmptyLinesAndComments: Pipe[F, String, String] = _.filter(_.trim.nonEmpty).filter(!_.startsWith("#"))

    private def dropHeader: Pipe[F, String, String] = _.drop(1)

    private def splitAndDropSummary: Pipe[F, String, List[String]] = _
      .map(s => s.split('|').toList)
      .filter(s => s(1) != "*")

    private def createRows: Pipe[F, List[String], RipeRecord] = _.collect {
      case registry :: cc :: typ :: start :: value :: date :: status :: extensions =>
        RipeRecord(registry, cc, typ, start, value, date, status, extensions.fold("")(_ + "|" + _))
    }

    protected def load(implicit ec: ECE, cs: ContextShift[F], as: Async[F]): Stream[F, RipeRecord] = {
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

* Let's switch back to `RegistryLoader` and create a companion object:
  ```scala
  object RegistryLoader {
    def ftp[F[_]](config: FtpConfig): RegistryLoader[F] = new FtpRegistryLoader[F](config)
  }
  ```

* Before creating a Postgres impementation we need doobie dependency in `build.sbt`:
  ```
  val DoobieVersion = "0.8.6"

    libraryDependencies ++= Seq(
      // ...
      "org.tpolecat"           %% "doobie-core"         % DoobieVersion,
      "org.tpolecat"           %% "doobie-postgres"     % DoobieVersion
      // ...
  ```

* Now let's create `RegistryPersister`:
  ```scala
  package org.covid82.registryloader

  import cats.effect.{Async, Blocker, ContextShift}
  import doobie.util.update.Update
  import fs2.{Pipe, Stream}
  import cats.syntax.apply._
  import cats.instances.list._
  import doobie.implicits._
  import doobie.util.ExecutionContexts
  import doobie.util.transactor.Transactor
  import doobie.util.transactor.Transactor.Aux

  object RegistryPersister {

    private def xa[F[_] : Async : ContextShift](
      service: String,
      user: String,
      pass: String
    ): Aux[F, Unit] = Transactor.fromDriverManager[F](
      driver = "org.postgresql.Driver",
      url = s"jdbc:postgresql://$service/registry?protocolVersion=3&stringtype=unspecified&socketTimeout=300&tcpKeepAlive=true",
      user = user,
      pass = pass,
      blocker = Blocker.liftExecutionContext(ExecutionContexts.synchronous)
    )

    private val drop = sql" DROP TABLE IF EXISTS row ".update.run

    private val create =
      sql"""
              CREATE TABLE row (
                id         SERIAL,
                registry   VARCHAR,
                cc         VARCHAR,
                typ        VARCHAR,
                start      VARCHAR,
                value      VARCHAR,
                date       VARCHAR,
                status     VARCHAR,
                extensions VARCHAR
              )
               """.update.run

    private val insert =
      """
        | insert into row (registry, cc, typ, start, value, date, status, extensions)
        | values (?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin

    def persist[F[_] : Async : ContextShift](
      service: String,
      user: String,
      pass: String
    ): Pipe[F, RipeRecord, Int] = in => Stream.eval[F, Int] {
      (drop, create).mapN(_ + _).transact(xa[F](service, user, pass))
    } *> in.chunkN(8096).map(_.toList).evalMap { rows =>
      Update[RipeRecord](insert).updateMany(rows).transact(xa[F](service, user, pass))
    }
  }
  ```

* Let's create a very simple `AppRoutes` object:
  ```scala
  package org.covid82.registryloader

  import cats.{Applicative, Defer}
  import org.http4s.HttpRoutes
  import org.http4s.dsl.Http4sDsl

  object AppRoutes {
    def monitoringRoute[F[_] : Defer : Applicative]: HttpRoutes[F] = {
      val dsl = new Http4sDsl[F] {}
      import dsl._
      HttpRoutes.of {
        case GET -> Root / "health" => Ok()
      }
    }
  }
  ```

* And now let's put everything together:
  ```scala
  package org.covid82.registryloader

  import cats.effect.{ExitCode, IO, IOApp, Sync}
  import cats.kernel.Monoid
  import org.covid82.registryloader.AppRoutes.monitoringRoute
  import org.covid82.registryloader.RegistryPersister.persist
  import org.http4s.server.blaze.BlazeServerBuilder
  import org.http4s.implicits._
  import fs2.Stream._
  import cats.kernel.instances.int.catsKernelStdGroupForInt

  object Main extends IOApp {

    val ftpConfig: FtpConfig = FtpConfig(
      path = "/pub/stats/ripencc/delegated-ripencc-latest",
      host = "ftp.ripe.net", port = 21,
      user = "anonymous", pass = ""
    )

    import scala.concurrent.duration._
    import fs2.Stream
    import cats.effect.{ConcurrentEffect, Timer, Async, ContextShift}
    import cats.syntax.apply._

    def server[F[_] : ConcurrentEffect : Timer]: Stream[F, Nothing] = BlazeServerBuilder[F]
      .bindHttp(host = "0.0.0.0", port = 8080)
      .withHttpApp(monitoringRoute[F].orNotFound)
      .serve.drain

    def log[F[_] : Sync](msg: String): Stream[F, Unit] = eval[F, Unit](Sync[F].delay(println(msg)))

    def count[F[_], A](fa: Stream[F, A]): Stream[F, Int] = fa.foldMap(_ => 1)

    def sum[F[_], A: Monoid](s: Stream[F, A]): Stream[F, A] = s.foldMonoid

    def load[F[_] : Timer : Async : ContextShift](
      service: String,
      user: String,
      pass: String
    ): Stream[F, Unit] = {
      val loader = RegistryLoader.ftp[F](ftpConfig)
      log("started loading registry") *> {
        val rows = loader.loadRows
        count(rows).flatMap(size => log(s"loaded $size records")) *> {
          sum(rows.through(persist(service, user, pass))).flatMap { count =>
            log(s"saved $count records into database")
          }
        }.drain
      }
    }

    override def run(args: List[String]): IO[ExitCode] = for {
      (service, user, pass, delay) <- IO.delay {
        val service = sys.env.getOrElse("DB_SERVICE", "localhost:5432")
        val user = sys.env.getOrElse("DB_USER", "postgres")
        val pass = sys.env.getOrElse("DB_PASS", "postgres")
        val delay = sys.env.getOrElse("LOAD_FREQUENCY", "5minutes")
        (service, user, pass, delay)
      }
      _ <- {
        import scala.util.Try
        val loadAndPersist = load[IO](service, user, pass)
        val duration = Try(Duration(delay))
          .map(duration => FiniteDuration(duration.length, duration.unit))
          .getOrElse(1.day)
        val stream = loadAndPersist ++ Stream.awakeEvery[IO](duration) *> loadAndPersist
        stream.drain.attempt.flatMap {
          case Left(throwable) => Stream.eval(IO.delay(println("error: " + throwable)))
          case Right(value) => Stream(value)
        }.compile.drain
      }.start
      _ <- server[IO].compile.drain
    } yield ExitCode.Success
  }
  ```

* Add environments variables in `values.xml`:
  ```
  env:
    DB_SERVICE:     postgres-db-postgresql.persistence.svc.cluster.local
    DB_USER:        postgres
    LOAD_FREQUENCY: 5minutes
  ```

* Create file `cronjob.yaml`:
  ```yaml
  {{- if .Values.knativeDeploy }}
    {{- else }}
  apiVersion: batch/v1beta1
  kind: CronJob
  metadata:
    name: {{ template "fullname" . }}
    labels:
      draft: {{ default "draft-app" .Values.draft }}
      chart: "{{ .Chart.Name }}-{{ .Chart.Version | replace "+" "_" }}"
  spec:
    schedule: "*/5 * * * *"
    jobTemplate:
      spec:
        template:
          spec:
            restartPolicy: OnFailure
            containers:
            - name: {{ .Chart.Name }}
              image: "{{ .Values.image.repository }}:{{ .Values.image.tag }}"
              command: ["java", "-XX:+UnlockExperimentalVMOptions", "-XX:+UseCGroupMemoryLimitForHeap", "-jar", "app.jar"]
              env:
                valueFrom:
                  secretKeyRef:
                    name: DB_PASS
                    key:  postgres-password
  {{- range $pkey, $pval := .Values.env }}
                - name: {{ $pkey }}
                  value: {{ quote $pval }}
  {{- end }}
  {{- end }}

  ```

* Commit the changes:
  ```bash
  cd $WORKSPACE_DIR/registry-loader
  git add .
  git commit -m "REGISTRY-LOADER-1: Introduced doobie"
  git push --set-upstream origin REGISTRY-LOADER-1
  ```

* Go to https://github.com/covid82/registry-loader, create pull request and merge the changes to `master`;

* Import the project into jx:
  ```
  jx create project
  ```

* Once the pipeline is complete, switch to master, checkout remote changes and merge master into `REGISTRY-LOADER-1`;