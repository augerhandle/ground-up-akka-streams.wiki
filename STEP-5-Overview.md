# Intro

In this step, we update the stream very slightly to illustrate a few things about *materialized results*. My objective is primarily to explain the materialized results concept, and the code changes are motivated primarily by that. In particular, the *sink* does something different in this step.

# Talking a bit about `Sink`s

## In the previous step

In the previous step, the sink was not terribly useful.

* It just logged the incoming `Double` data stream.
* After that, the values are effectively dropped. Nothing else happens to them, and they *disappear*.


Here's is the relevant code from the previous step.

``` scala
    val sink   : Sink[Double, Future[Done]] = Sink.foreach[Double]( x => log.info( s"x=${x}" ))
```

There are a few things about this code that we did not explain in the previous step. Let's do it now. 

* The value of `sink` is created from an off-the-shelf sink *factory*, `foreach`. 
* That factory method is parameterized by a lambda 
* The purpose of that lambda is to tell the sink what to do with each item in the stream. 
* In this case, the lambda takes its `Double` input `x`, calls `log.info()` to display some information about `x` (no fireworks, here).
* The behavior of the sink returned by `foreach` is that each data item is then *thrown away* after the lambda is called. (The lambda is the last stage in thegraph where anything can be done with the iterms in the stream.) 
* Finally, the specific *type* of the sink here is `Sink[Double, Future[Done]]`. The first type parameter, specifies the expected type of the items arriving in the sink. The second type parameters `Future[Done]` specified the type of the *materialized result* returned by the sink -- the sink's final result that is generated when the stream is finished running. 

`foreach` and other sink factory methods are documented on [this page](http://doc.akka.io/api/akka/current/akka/stream/scaladsl/Sink$.html).

## In this step

In this step, the sink does a little bit of analysis and results some results of that analysis.

* It just logged the incoming `Double` data stream.
* After that, the values are effectively dropped. Nothing else happens to them, and they *disappear*.


Here's is the relevant code from the previous step.

``` scala
    val sink   : Sink[Double, Future[Double]] = Sink.fold[Double,Double](0.0)( updateRunningSum )
```
where instead of encoding what could be a lambda directly in this line of code, we instead have factored that logic into a separate method, `updateRunningSum`. (This is only for readability.) That method calculates a running some of all the data items coming into the sink and logs each of the updates to that running sum. (The logging is not essential to the sink, obviously, but it does allow us to display each step in order to verify that the final sum is indeed correct..)

``` scala
  def updateRunningSum( initialRunningSum : Double, newItem : Double ) : Double =
  {
    val updatedRunningSum : Double = initialRunningSum + newItem
    log.debug( s"${initialRunningSum} + ${newItem} = ${updatedRunningSum}" )

    updatedRunningSum
}
```
