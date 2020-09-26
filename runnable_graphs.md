# Runnable Graphs

![Runnable Graph](images/runnable_graph.png)
- Sources, Sinks, and Flows don't do anything by themselves. They are merely templates.
- In order to initiate the flow of data you must connect all inputs and outputs in the Source/Sinks/Flows. 
  This creates a Runnable Graph.
- Once a runnable graph is created, the data can start flowing.

## Building Runnable Graphs
```scala
val mat: NotUsed = Source(1 to 10)
    .via(Flow[Int.map(_ * 2)])
    .to(Sink.foreach(println))
    .run()
``` 
- A RunnableGraph can be created simply using the `via` and `to` methods on a Source.
    - `via` connects a Flow to the Source and returns a new Source
    - `to` connects a Sink to the Source and returns a RunnableGraph
- A RunnablGraph can be executing using the `run` method.
    - This returns the materialized value of the graph.
    
```scala
val sink: Sink[Any, Future[Done]] = 
    Sink.foreach[Any](println)

val flow: Flow[String, Seq[String], NotUsed] = 
    Flow[String].map(_.split(" "))

val newFlow: Flow[String, String, NotUsed] = 
    flow.via(Flow[Seq[String]].map(_.mkString(",")))

val newSink: Sink[String, NotUsed] = flow.to(sink)
```
- `via` and `to` can also be run on a Flow.
    - `via` connects a Flow to another Flow and returns a new Flow
    - `to` connects a Flow to a Sink and returns a new Sink.
    
## Materialization
- Materialization is the act of allocating the necessary resources to run the stream.
- Materialization occurs when terminal operations are performed on the stream.
- Terminal operations include run, runWith etc.

## Materialized Values
- Each stage in the stream is capable of producing a `Materialized Value`.
- The materialized value is the result of materializing the stage.
- Materialized values are passed to the next stage. It is up to the user to determine how to use them in that stage.
- The materialized value is returned when the stream is run (not when it completes).

## Accessing Materialized Values
```scala
val source = Source.tick(1.second, 1.second, "Hello World")
val sink = Sink.foreach[Any](println)
val flow = Flow[String].map(_.split(" "))

val matSource: Cancellable = source.to(sink).run()

val matFlow: NotUsed = source.viaMat(flow)(Keep.right).to(sink).run()

val matSink: Future[Done] = source.toMat(sink)(Keep.right).run()
```
- `to` materializes the value from the stage it is called on.
- `toMat` allows you to transform/combine the materialized values.
    - `toMat` accepts a `Sink` and a function to combine materialized values.
    - `Keep` includes predefined functions for `both, left, right`.
        - `Keep.right` materialized value of the Sink
        - `Keep.left` materialized value of the Source
- `viaMat` similar to `toMat` but operates on a Flow instead of a Sink.
- `run` executes the `RunnableGraph` and returns the materialized value. 

## Shortcuts
```scala
Source(1 to 10).runWith(sink.foreach(println))
Source(1 to 10).runForeach(println)
val sumFold: Future[Int] = Source(1 to 10).runFold(0)(_ + _)
val sumReduce: Future[Int] = Source(1 to 10).runReduce(_ + _)
```
- `runWith` attaches the supplied `Sink` and runs the graph.
- `runForeach` creates and runs a Sink.foreach on the Source.
- `runFold` creates and runs a Sink.fold on the Source.
- `runReduce` creates and runs a Sink.reduce on the Source.
- Each returns the materialized value from the Sink.