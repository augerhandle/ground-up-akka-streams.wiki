# Intro

In this step, we update the stream very to illustrate a few things about *materialized results*. My objective is primarily to explain the concept. The code changes are motivated by that. In particular, the *sink* does something different in this step. The change in our choice of sink will help clarify this notion of *materialized results*.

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

In this step, the sink does a little bit of analysis and generates final results of that analysis.

* It updates a running sum of the data coming into the sink.
* It logs the update of the running sum as each item arrives.
* When the sink terminates (when the last stream items arrives), the running sum is the *result* of the sink.


Here's is the relevant code.

``` scala
    val sink   : Sink[Double, Future[Double]] = Sink.fold[Double,Double](0.0)( (sum, x) => updateRunningSum(sum,x) )

```
Let's dissect this.

* In this step, the value of `sink` is created from the sink *factory*, `fold`. (I will not explain *folds* here. Suffice it to say that this sink is *folding over* the incoming stream values.)
* That factory method is parameterized by a the initial fold accumulator, which in this case is the 0.0 (the initial value of the running sum).
* That factory method is also parameterized by a lambda.
* The purpose of that lambda is to tell the sink what to do during each step in the fold. 
* In this case, the lambda is similar to all fold logic. Its inputs are the current value of the accumulator (ie, running sum) and the newly arriving stream item, `x`. It added the incoming value to the incoming accumulator and returns the updated accumulator (the updated running sum). For readability, the details of this update are factored into a separate method, `updateRunningSum`, so we can log some info so we can see each item as it arrives to satisfy ourselves that the final running sum is indeed correct.
* Finally, the specific *type* of the sink here is `Sink[Double, Future[Double]]`. The first type parameter, specifies the expected type of the items arriving in the sink. The second type parameters `Future[Double]` specifies the type of the *materialized result* returned by the sink -- the sink's final result that is generated when the stream is finished running. In this case, our fold returns a `Double` running sum, but the folding sink always returns the final result wrapped in a `Future` to allow for sink logic that takes an indeterminate amount of time.


