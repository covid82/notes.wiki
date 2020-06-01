# Prerequisites
* java 11
* scala 2.13
* sbt

# Plan:
* [Script 1: create a simple http4s service with fs2 in effect F[_]](https://github.com/covid82/notes/wiki/Locator-Service:-Script-1);
* [Script 2: extend the service to initialize with IP mapping from RIPE](https://github.com/covid82/notes/wiki/Locator-Service:-Script-2);
* [Script 3: extands the service to start serving requests providing country code by IP address](https://github.com/covid82/notes/wiki/Locator-Service:-Script-3)
* [Script 4: add distributed tracing to our service](https://github.com/covid82/notes/wiki/Locator-Service:-Script-4);
* [Script-5: add reload functionality](https://github.com/covid82/notes/wiki/Locator-Service:-Script-5);
* Script 6: improve the service by saving IP addresses into a Postgres table with Doobie which allows versioning;
* Script 7: move persistence part into a separate service;
