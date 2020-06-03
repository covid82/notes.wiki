In this episode we:
* install distributed tracer Jaeger;
* extend the service to send traces to Jaeger;

# Script 4

## Jaeger Installation

* Login to AWS and make sure K8S cluster is running;

* Initialize `helm`, add `jaeger1 repository and update the repos:
  ```
  helm init --wait
  helm repo add jaegertracing https://jaegertracing.github.io/helm-charts
  helm repo update
  ```

* Configure `tiller`:
  ```
  kubectl --namespace kube-system create serviceaccount tiller
  kubectl --namespace kube-system create clusterrolebinding tiller-cluster-admin --clusterrole=cluster-admin --serviceaccount=kube-system:tiller
  kubectl --namespace kube-system patch deploy tiller-deploy -p '{"spec":{"template":{"spec":{"serviceAccount":"tiller"}}}}'
  ```

* Verify configuration change:
  ```
  kubectl --namespace kube-system get deploy tiller-deploy -o yaml
  ```
  the output should contain:
  ```
  serviceAccount: tiller
  serviceAccountName: tiller
  ```

* Create namespace where we will install jaeger to:
  ```
  kubectl create namespace tracing
  ```

* Install `jaeger`:
  ```
  helm install jaegertracing/jaeger --name jaeger \
                                    --namespace tracing \
                                    --set query.ingress.enabled=true \
                                    --set query.ingress.hosts[0]=jaeger.covid82.org \
                                    --set cassandra.config.max_heap_size=1024M \
                                    --set cassandra.config.heap_new_size=256M \
                                    --set cassandra.resources.requests.memory=2048Mi \
                                    --set cassandra.resources.requests.cpu=0.4 \
                                    --set cassandra.resources.limits.memory=2048Mi \
                                    --set cassandra.resources.limits.cpu=0.4
  ```

## Add Tracering to App

* Export workspace directory path:
  ```
  export WORKSPACE_DIR=$HOME/dev/workspaces
  ```

* Switch to master branch, pull changes and create a new git branch LOCATOR-4 from master;

* We will need a Natchez library. So let's update `build.sbt`:
  ```
    val NatchezVersion = "0.0.10"

    libraryDependencies ++= Seq(
      // ...
      "org.tpolecat"           %% "natchez-jaeger"      % NatchezVersion,
      "org.tpolecat"           %% "natchez-core"        % NatchezVersion
      // ...
  ```

* It is also necessary to add `assebmlyMergeStrategy` to `build.sbt` in order to prevent `slf4j` conflict:
  ```
  assemblyMergeStrategy in assembly := {
    case PathList("org", "slf4j", xs@_*) => MergeStrategy.first
    case x => (assemblyMergeStrategy in assembly).value(x)
  }
  ```

* Let's configure Jaeger entory point in object `Main`:
  ```scala
  import cats.effect.{Sync, Resource}
  import natchez.EntryPoint
  import natchez.jaeger.Jaeger
  import io.jaegertracing.Configuration.{SamplerConfiguration,ReporterConfiguration}

  def entryPoint[F[_] : Sync]: Resource[F, EntryPoint[F]] = Jaeger.entryPoint[F]("locator") { conf =>
    Sync[F].delay(conf
      .withSampler(SamplerConfiguration.fromEnv())
      .withReporter(ReporterConfiguration.fromEnv())
      .getTracer
    )
  }
  ```

* And change function `run` to use the entry point (let's make both entryPoint and blocker implicit):
  ```scala
  import cats.syntax.apply._

  override def run(args: List[String]): IO[ExitCode] =
    Blocker[IO].use { implicit blocker =>
      entryPoint[IO].use { implicit entryPoint =>
        IO(println(sys.env)) *> AppServer
          .stream[IO](ripeConfig)
          .compile
          .drain
          .as(ExitCode.Success)
      }
    }
  ```

* Now we need to change the signature of function `stream` in object `AppServer` by adding an `entryPoint` and making both `blocker` and `entryPoint` implicit arguments:
  ```scala
  import natchez.EntryPoint

  def stream[F[_] : ConcurrentEffect : ContextShift : Timer](ripeConfig: RipeConfig)(implicit
    blocker: Blocker,
    entryPoint: EntryPoint[F]
  ): Stream[F, Nothing] = ...
  ```

* And, finally, let's use the entry point in `AppRoutes`:
  ```scala
  import cats.effect.{Effect, ContextShift, Timer}
  import natchez.EntryPoint

  def apiRoutes[F[_] : Effect : ContextShift : Timer](registry: IpRegistry)(implicit
    entryPoint: EntryPoint[F]
  ): HttpRoutes[F] = {
    val dsl = new Http4sDsl[F] {}
    import dsl._
    import org.http4s.circe.CirceEntityEncoder._
    import io.circe.generic.auto._
    import cats.syntax.apply._
    HttpRoutes.of[F] {
      case GET -> Root / "api" / "locate" / InetAddressVar(ip) => entryPoint.root("locate").use { span =>
        RipeService.find(ip)(registry) match {
          case Some(country) =>
            span.put("ip" -> ip, "country" -> country) *> Ok(Location(ip, country))
          case None =>
            span.put("ip" -> ip) *> NotFound("Not Found")
        }
      }
    }
  }
  ```

* Now we have to configure Jaeger client for which we need to add the following env variables to `values.yaml`:
  ```yaml
  env:
    JAEGER_SAMPLER_TYPE: const
    JAEGER_SAMPLER_PARAM: 1
    JAEGER_REPORTER_LOG_SPANS: true
    JAEGER_ENDPOINT: "http://jaeger-collector.tracing.svc.cluster.local:14268/api/traces"
  ```

* Add the newly created files to the repo, commit and push the changes:
  ```
  cd $WORKSPACE_DIR/locator
  git add .
  git commit -m "LOCATOR-4: Introduced Jaeger distributed tracing"
  git push --set-upstream origin LOCATOR-4
  ```

* Go to https://github.com/covid82/locator, create pull request and merge the changes to master;

* Jenkins X should build and deploy the app into `jx-staging`. Once it is done:
  * go to http://jaeger.covid82.org;
  * then go to http://jx-locator.jx-staging.covid82.org/api/locate;
  * go back to http://jaeger.covid82.org and force refresh the page select `locator` and press `search` button. Voila! You should see the trace record!

# What's Next?

[Locator-Service:-Script-5](https://github.com/covid82/notes/wiki/Locator-Service:-Script-5)