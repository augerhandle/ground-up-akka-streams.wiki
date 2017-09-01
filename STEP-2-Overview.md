# Intro

In this step, we take a tiny step forward. We add the following things to our app.

* logging
* creation of an Akka `ActorSystem`
* creation of a `Runner` class that the app will delegate most of the work to. (It's this class where we'll put most of the Akka Streams stuff in later steps.)

# The Code

## The main application
The main application now looks like this.

``` scala
object MainApp extends App {
  val actorSystem = ActorSystem("MainActorSystem")
  val logger = actorSystem.log 
  logger.debug( s"created ${actorSystem.name}")

  this.run()

  logger.debug( s"terminating ${actorSystem.name}" )
  actorSystem.terminate()

  def run() : Unit = 
  {
    val runner = new Runner( actorSystem )
    runner.run()
  }
}
```
So here you see it all: the logging, the creation of an `ActorSystem` and the delegation to a newly created `Runner` instance.

## Terminating a running actor system

One note about this main app is worth pointing out: the call to `actorSystem.terminate()` is needed in order to shut the application down. Without this call, the application will sit and happily wait forever for the `ActorSystem` to terminate, which it will never do. So instead of forcing you to explicitly abort the program (eg, Cntl-C), we call the `terinate()` method, since all the action is over by the time `run()` returns. 

It is not our objective to discuss this aspect of the Akka ecosystem, but ... well, there you have it.

## The `Runner` class

The `Runner` class is where we will do most of our work. It is simple, but it will grow in the next few steps.

``` scala
class Runner( actorSystem : ActorSystem ) {
  val log : LoggingAdapter = actorSystem.log
  log.debug( s"Runner created using ActorySystem ${actorSystem.name}" )

  def run() 
  {
    log.info("hi")
  }
}
```
An `ActorSystem` is passed in, because we'll need it later when be start running Akka Streams. And we use the Akka logger (rather than creating one ourselves), since `akka.event.LoggingAdapter` ensures that the log messages we generate are *asynchronously* processed, helping to ensure that the main processing thread is not slowed down by logging.

# Config files

The only other moving parts in this branch are the config file `application.conf` and the logging config file `logback.xml`. Both of these are in the resources directory, `ground-up-akka-streams/src/main/resources/`. 

## `application.conf`

Akka is configured using `Typesafe config`. In most cases, `Typesafe config` files are named, `application.conf`, which is the case here. For more information about that config file format, see [this page](http://doc.akka.io/docs/akka/2.5.3/scala/general/configuration.html). 

For now, all we're doing is configuring some logging behaviors. (The `log-config-on-start` is an interesting setting; when enabled is dumps the values of all the Akka configuration parameters to the log file. This is a good way to get a flavor of what kinds of capabilities Akka has.)

## `logback.xml`

Akka uses SLF4J logging. Because it's the default, we're using the `logback` backend. For more information about Akka logging, see [this page](http://doc.akka.io/docs/akka/2.5.3/scala/logging.html).

Akka does some logging internally, and this log config file governs the behavior of those log messages as well as the messages we generate ourselves. 
