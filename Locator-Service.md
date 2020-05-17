# Prerequisites
* java 11
* scala 2.13
* sbt

# Plan:
* [Script 1: create a simple http4s service with fs2 in effect F[_]](https://github.com/covid82/notes/wiki/Locator-Service:-Script-1);
* Script 2: extend the service so that:
  * the service read IP mapping on start;
  * once the mapping is loaded and verified started to serve requests providing country code by IP address;
* Script 3: improve the service by saving IP addresses into a Postgres table with Doobie which allows versioning;
* Script 4: move persistence part into a separate service;
