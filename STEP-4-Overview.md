# Intro

In this step, we don't create anything different from what you saw in the previous step. It's the same stream composed from the same source, flows and sink. 

What we do here is explicitly declare the types of all the objects. 

IMHO this helps in two ways.
1. It clarifies the types of the stream elements as the data work their way down the pipe. It is possible for the type of the data to change as you process them, and we clarify the by explicitly annotating the types.
1. It makes the types of the so-called materialized results explicit. I found this concept extremely difficult to understand until I finally worked with fully declared types, because in the code from the previous step, the notion of a materialized result is (frankly) *invisible*. How can you learn something that you don't see!?

I confess, you do not need to understand materialized results to understand the stream in this particular example. But in the next step you will. By having revealed these materialized types explicitly in the types, it'll be easier to explain what the heck materialized results are in the first place. (Be patient; we'll get there.)

# The Code

Here is the `run()` method for this step. It's functionally identical to the code in the previous step. We're just declaring types.

``` scala
def run() 
  {
    // Create a "source", several "flows" and a "sink".
    val source : Source[Int, NotUsed]       = Source(1 to 10)
    val flow1  : Flow[Int, Int, NotUsed]    = Flow[Int].map( i => i + 1 )
    val flow2  : Flow[Int, Int, NotUsed]    = Flow[Int].filter( i => i % 2 == 0 )
    val flow3  : Flow[Int, Double, NotUsed] = Flow[Int].map( i => i * 3.0 )
    val sink   : Sink[Double, Future[Done]] = Sink.foreach[Double]( x => log.info( s"x=${x}" ))

    // wire up the components into a graph
    val graph : RunnableGraph[NotUsed] = 
      source
        .via(flow1)
        .via(flow2)
        .via(flow3)
        .to(sink)

    // run the graph
    log.debug( s"Running the graph using ActorySystem ${actorSystem.name}" )
    implicit val actorMaterializer = ActorMaterializer()(actorSystem)
    val graphResult : NotUsed = graph.run()
}
```
# The Types

## Components

`Source` is a generic type. It has two type parameters. 
* The first (`Int` in this case) is the type of the data items emitted by the source.
* The second (`NotUsed` in this case) is the type of the result returned by the source.

Wait. What? There's a difference between the data emitted by the source and a result returned by the source!?
Yes, there's a difference. The job of the source is to churn out data. But the source itself is an object, and it might very well have internal state that it needs to expose to you in order for you to use it appropriately. This internal state is made available by the so-called materialized result of the source. In this case, our source is so ridiculously simple (just a set of integers) that the source does not in fact have any useful state to give us. So the type of the materialized result is `NotUsed`.

`Flow` is a generic type. It has three type parameters.
* The first is the type of the incoming stream of data items.
* The second is the type of the outgoing stream of data items.
* The last is the type of the result returned by the flow -- the type of the materialized result returned by the flow component.

In our code, we create three flows. Two of them map from integers to integers, but the third one maps from integers to doubles. 

`Sink` is a generic type . It has two type parameters.
* The first is the type of the incoming stream of data items. These are the data that are going to be *swallowed* by the sink.
* The second is type of the materialized result returned by the sink object, `Future[Done]` in this case. (We will explore more details of `Future[Done]` in subsequent steps. So don't sweat it, now.

## RunnableGraphs

When we stitch together our components, the type of the result is a `RunnableGraph`. Graphs also return a materialized result. The type of that result is the one type parameter, which in this case is `NotUsed`. Just *why* it's `NotUsed` in this example (and why not `Future[Done]`) requires a deeper understanding, which we will explore in subsequent steps.

# `run()` has a return result!?

One thing that is different in the line of code that runs the graph in this step (as compared to the previous step) is that we're now explicitly capturing a value returned by the method. In the previous step, we just ignored it.

In fact, for this particular graph, there is no useful information returned by the `run()` method. So we could have left it off. But there are circumstances where we want (indeed must have) a result result. And if all you know about `run()` is that it runs things, and you don't realize it returns a result, then... well, you only have half the story.

So even though this line of code

``` scala
    val graphResult : NotUsed = graph.run()
``` 

pretty clearly suggests that `run()` didn't have anything terribly useful to return, it turns out that this is an artifact of the particular stream we've constructed. There are streams where the result contains *real* information. We'll get to those in subsequent steps.