In this episode we:
* create a simple Http4s service with FS2 in effect of `Stream[F, _]`!

# Script 1

* Export work space directory path:
  ```
  export WORKSPACE_DIR=$HOME/dev/workspaces
  ```

* Switch to the dir where you keep your projects:
  ```
  mkdir -p $WORKSPACE_DIR && cd $WORKSPACE_DIR
  ```

* Create a simple http4s project from an http4s.g8 template:
  ```
  sbt new http4s/http4s.g8 --name=locator
  ```

* Go to https://github.com/new create a repo `locator` and save repo URL as an env variable:
  ```
  export LOCATOR_REPO_URL=<put your repo url here>
  ```
* Setup git properties:
  ```
  git config --global user.email "<your email>"
  git config --global user.name "<your username>"
  git config --global user.password "your password"
  git config --global core.autocrlf true
  ```

* Switch dir and remove unused files:
  ```
  cd $WORKSPACE_DIR/locator
  rm -rf src/main/scala/*
  rm -rf src/main/resources/META-INF
  rm -rf src/test/scala/*
  rm native-image-readme.md
  ```

* Create file .gitignore:
  ```
  .idea
  target
  ```

* Commit the code into gitub:
  ```
  git init
  git add .
  git commit -m "Initial commit"
  git remote add origin $LOCATOR_REPO_URL
  git push origin master
  ```
* Open the project in Idea;

* Create a new git branch `LOCATOR-1` from `master`;

* Create package `org.covid82.locator`;

* Create scala object `Main` in that package;
  ```scala
  package org.covid82.locator

  import cats.effect.{ExitCode, IO, IOApp}

  object Main extends IOApp {
    override def run(args: List[String]): IO[ExitCode] = ???
  }
  ```

* Create another scala object `AppServer` in the same package:
  ```scala
  package org.covid82.locator

  import cats.effect.{ConcurrentEffect, Timer}
  import fs2.Stream
  import org.http4s.server.blaze.BlazeServerBuilder

  object AppServer {
    def stream[F[_] : ConcurrentEffect : Timer]: Stream[F, Nothing] = {
      BlazeServerBuilder[F]
        .bindHttp(8080, "0.0.0.0")
        .withHttpApp(???)
        .serve
    }.drain
  }
  ```

* Create one more scala object `AppRoutes` in the same package:
  ```scala
  package org.covid82.locator

  import cats.effect.Sync
  import org.http4s.HttpRoutes
  import org.http4s.dsl.Http4sDsl

  object AppRoutes {
    def monitoringRoutes[F[_] : Sync]: HttpRoutes[F] = {
      val dsl = new Http4sDsl[F] {}
      import dsl._
      HttpRoutes.of[F] {
        case GET -> Root / "health" => Ok("The application is up and running")
      }
    }
  }
  ```

* Go back to `AppServer` and pass `monitoringRoutes` into `withHttpApp`:
  ```scala
  package org.covid82.locator

  import cats.effect.{ConcurrentEffect, Timer}
  import fs2.Stream
  import org.http4s.server.blaze.BlazeServerBuilder
  import org.http4s.implicits._                                    // <==

  object AppServer {
    def stream[F[_] : ConcurrentEffect : Timer]: Stream[F, Nothing] = {
      BlazeServerBuilder[F]
        .bindHttp(8080, "0.0.0.0")
        .withHttpApp(AppRoutes.monitoringRoutes[F].orNotFound)     // <==
        .serve
    }.drain
  }
  ```

* Update `Main` to call `AppServer.steam` in effect of IO:
  ```scala
  package org.covid82.locator

  import cats.effect.{ExitCode, IO, IOApp}
  import cats.syntax.functor._                                     // <==

  object Main extends IOApp {
    override def run(args: List[String]): IO[ExitCode] = AppServer // <==
      .stream[IO]                                                  // <==
      .compile                                                     // <==
      .drain                                                       // <==
      .as(ExitCode.Success)                                        // <==
  }
  ```

* Run the application locally:
  ```
  sbt run
  ```

* Open http://localhost:8080/health in browser;

* Add the files to repo, commit and push the changes:
  ```
  cd $WORKSPACE_DIR/locator
  git add .
  git commit -m "LOCATOR-1: Implemented a simple http4s service providing health endpoint"
  git push --set-upstream origin LOCATOR-1
  ```

* Go to https://github.com/covid82/locator, create pull request and merge the changes to master;

# Kubernetes

* Login to AWS and make sure K8S cluster is running;

* Run jx command:
  ```
  jx create project
  ```

* Select 'Import code from a github repository' and confirm git user name;

* Select repository 'locator'. This should trigger a build and deploy of the newly imported project.

* Once the pipeline is complete open http://jx-locator.jx-staging.covid82.org/health in a browser;

# What's Next?

[Locator-Service:-Script-2](https://github.com/covid82/notes/wiki/Locator-Service:-Script-2)