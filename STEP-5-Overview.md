# Intro

In this step, we update the stream very slightly to illustrate a few things about *materialized results*. My objective is primarily to explain the materialized results concept, and the code changes are motivated primarily by that. In particular, the *sink* does something different in this step.

# Talking a bit about `Sink`s

## In the previous step

In the previous step, the sink was not terribly useful.

* It just logged the incoming `Double` data stream.
* After that, the values are effectively dropped. Nothing else happens to them, and they *disappear*.



## In this step

In the previous step, the sink was not terribly useful. It just logged the data 
Whereas the sink in the previous step just logged the data items (at which point they dropped off into the ether),
* in this step, the sink does some analysis on the final data stream and returns the results of that analysis.
