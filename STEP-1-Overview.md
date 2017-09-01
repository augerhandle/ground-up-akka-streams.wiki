# Intro

Ok, this step is ridiculously simple. There's not any Akka Streams in it at all! It's just a simple Scala hello-world kind of thing.

Still, this repo is presenting this stuff from the *ground up*. This branch represents *ground level*, which consists of

* getting the code base in place
* getting the SBT build infrastructure in place
* creating a simple app that you can run with `sbt run`

The app code is in `MainApp.scala` and looks like this:

# The Code

``` scala
object MainApp extends App {
  lazy val greeting: String = "hello"

  println(greeting)
}
```