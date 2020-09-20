# 1 Introduction

## What are Streams
- Streams are sequences of data, divided up into individual elements.
- The Size of the stream may not be known, or maybe infinite.
- Often streams are too large to fit in memory
- Examples
    - Twitter "firehose" of Tweets
    - Live video streams
    - Data from a fitness tracker
    - ETL (Extract, Transform, Load)
## Reactive Streams
<p>
Reactive streams is an initiative to provide a standard for asynchronous stream processing with non-blocking backpressure.
This encompasses efforts aimed at runtime environments(JVM and javascript) as well as network protocols.
</p>
    
## Why Reactive Streams
- How can we consume a stream of data in an asynchronous fashion ?
- How can we prevent an asynchronous stream from overwhelming a slow consumer ?
- How can we maintain ordering guarantees even while processing things asynchronously ? 

## Reactive Streams Components
- Publisher - Publishes data into the stream
- Subscriber - Consumes data from the stream
- Processor - Acts as both a publisher ans a subscriber, obeying the contract for each
- Subscription - Connects a Subscriber to a Publisher in order to initiate the message flow

## Backpressure
![Backpressure](images/backpressure.png)
- Backpressure is implemented using a pull/push mechanism.
- Subscribers signal demand. Demand is sent upstream via subscription.
- Publishers receive demand and push data (if available) downstream.
- Publishers are forbidden from pushing more than the demand.

## Akka Streams Relationship to Reactive Streams
- Akka Streams is built on the concepts and interfaces of Reactive Streams but provides an API that is geared towards end-users.
- Exposes some points for interoperability between Reactive Streams and Akka Streams.
 
## Akka Streams Relationship to Akka Actors
- Actors consume streams of data in the form of messages.
- It can be tedious and error prone to implement streams with backpressure between actors manually.
- Akka Streams provides a higher level api for stream processing, backed by akka actors.
- Akka Streams provide statically typed guarantees that prevent wiring errors.

## What is an Akka Stream ?
- Data flows through a chain of processing stages.
- Stages consists of zero or more inputs and zero or more outputs.
- Stages must have at least one or more input or output.
- By default stages are fused together to run synchronously inside a single actor (More on fusion later), but can be made to run asynchronously in separate actors.

## Linear Streams
![Linear Stream](images/linear_stream.png)
- Sources - The "source" of data in the stream
- Sinks - The "destination" for the data in the stream
- Flows - Transformations to the data in the stream
- Runnable Graphs - A stream where all inputs and outputs are connected

- Each stage in the stream can be executed synchronously or asynchronously.
- In most cases, element order is preserved.
- Backpressure is propagated from downstream stages to upstream.
- Liner Streams are often sufficient for most use cases.

## Graphs
![Graphs](images/graphs.png)
- Junctions - Branch points in the stream (e.g. fan-in, fan-out).
- Graphs allows us to build complex flows of data with multiple inputs and outputs.

## A Simple Stream
```scala
Source(1 to 10)
    .via(Flow[Int].map(_ * 2))
    .to(Sink.foreach(println))
    .run
```
- The Source emits numbers 1 to 10.
- The Flow multiplies each number by 2.
- The Sink then prints each resulting value.
- Running this will produce the numbers 2, 4, 6, ... 20 one per line.

## Graph Stages are Templates
- Sources/Flows/Sinks/Junctions are immutable,  re-usable templates.
- They contain instructions on how to produce/transform/consume data.
- By themselves they do nothing.
- In order to start the flow of data, the graph must first be materialized.

## Materialization
```scala
implicit val materializer = ActorMaterializer()
```
- Materialization is the act of allocating resources to the stream.
- Occurs when all stages in the stream are connected and the stream is run.
- Running the stream results in Materialized Values being produced.
- Each stage is capable of producing a single Materialized Value.
- Materialized values are separate from the elements being produced/transformed/consumed by the stage.
- An implicit Materializer is required.

## Materialized values in the exercises
- Typically we will use `NotUsed` for a materialized value.
- `NotUsed` indicates that the materialized value is not important in this stage.
- Exception to this are Sinks where we may actually be interested in the resulting value.
 
## Exercise
![Exercise](images/exercise-00.png)