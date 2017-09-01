# Intro

In this step, we (finally) start working with Akka streams.

* We create a *source* for data that is sent thru the stream. Sources are the genesis of the data in a stream. In this case, we just send a bunch of integers along.
* We create a set of processing steps (called *flows*) that get hooked together for form the computational core of the stream. There are a number of different kinds of things that you can do to the data with Akka Streams, we only scrape the surface, here.
* We create a *sink*, which is the final step in a stream. Sinks are where a stream ends.
* We composed all those pieces together into a *graph*.
* And finally, we *run* the graph.

That's what this step is all about.

# The Code

Everything new in this step is contained in the `Runner` class. So there's nothing else we need to discuss.
Here's a summary of what's new in that class.

## imports

The imports give you a flavor of the *entities* that the streams API introduces.

``` scala
import akka.actor.{ ActorSystem }
import akka.event.{ LoggingAdapter }
import akka.stream.{ ActorMaterializer }
import akka.stream.scaladsl.{ Source, Sink, Flow }
```
We've seen `ActorSystem` and `LoggingAdapter`, already. We've discussed `Source`, `Sink` and `Flow` above.
And `ActorMaterializer` is similar to what's often called a *context*. It's the machine that allows you to actually
start a stream running.

## `run()`

The `run()` method is where we construct and run the stream. It looks like this.

``` scala
  def run() 
  {
    // Create a "source", several "flows" and a "sink".
    val source = Source(1 to 10)
    val flow1 = Flow[Int].map( _ + 1 )
    val flow2 = Flow[Int].filter( _ % 2 == 0 )
    val flow3 = Flow[Int].map( _ * 3.0 )
    val sink = Sink.foreach[Double]( x => log.info( s"x=${x}" ))

    // wire up the components into a graph
    val runnableGraph = 
      source
        .via(flow1)
        .via(flow2)
        .via(flow3)
        .to(sink)

    // run the graph
    log.debug( s"Running the graph using ActorySystem ${actorSystem.name}" )
    implicit val actorMaterializer = ActorMaterializer()(actorSystem)
    runnableGraph.run()
}
```
There are three phases to this code.

* create the _pieces_ : a `Source`, a `Sink`, and a bunch of `Flow`s. Think of these as *building blocks* that you may use to compose your stream.
* _glue_ the pieces together: in this case using the `via()` and `to()` methods.
* _run_ the stream : By calling `run()` (or one of the various similar Akka Stream methods), you *materialize* the stream; you *bring it into existence*; you start the data flowing downstream from the source, thru the various flows, and finally into the sink.

Many introductions to Akka Streams condense all of this into a single, combined step. I find it easier to understand how the API works by keeping those steps explicitly separate. 

Now I confess, there's a lot going on here, and understanding exactly what is going on requires understanding what the *types* of the objects are. Yet, this code is using Scala's type interference to hide the types. 

In the next step, we'll look at the underlying types.

