# Prerequisites
* java 11
* scala 2.13
* sbt

# Plan:
* Part 1: create a simple http4s service with fs2 in effect F[_];
* Part 2: extend the service so that:
  * the service read IP mapping on start;
  * once the mapping is loaded and verified started to serve requests providing country code by IP address;
* Part 3: improve the service by saving IP addresses into a Postgres table with Doobie which allows versioning;
* Part 4: move persistence part into a separate service;
