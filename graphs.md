# Graphs
![Junctions](images/junctions.png)
- Graphs introduces the concept of Junctions.
- Sources/Sinks/Flows are graph elements with a single input and/or output.
- Junctions allow for multiple inputs/outputs.
- Basic Junction types are fan-in and fan-out

## Fan Out Junctions
![Fan Out](images/fan_out.png)
- Broadcast[T] - (1 input, N outputs) Incoming elements are emitted to all outputs.
- Balance[T] - (1 input, N outputs) Incoming elements are emitted to one of the outputs(first available)
- UnzipWith[In, A, B, ...] - (1 input, N outputs) Uses a function to convert 1 input element into N output elements and emits one to each output.
- UnZip[A, B] - (1 input, 2 output) Splits a stream of Tuple2[A, B] into two streams of A and B.

## Fan In Junctions
![Fan In](images/fan_in.png)
- Merge[In] - (N inputs, 1 output) randomly selects from inputs and pushes to a single output.
- MergePreferred[In] - (N inputs, 1 output) similar to Merge, but one input is given higher priority over all others.
- ZipWith[A, B, ..., Out] - (N inputs, 1 output) Uses a function to take one element from eeach input and convert them all into a single output.
- Zip[A, B] - (2 inputs, 1 output) Zips two streams of A and B into a single stream of Tuple2[A, B]
- Concat[A] - (2 inputs, 1 output) concatenates two streams. Consumes one completely before the other.

## Graph DSL
![Graph DSL](images/graph_dsl.png)
- A Graph DSL is provided to simplify the creation of complex graphs.
- Designed to make it easier to translate drawings into code.
- import `GraphDSL.Implicits._` to enable the DSL.

## Closed Graphs
```scala
RunnableGraph.fromGraph(GraphDSL.create() {
  implicit builder: GraphDSL.Builder[NotUsed] =>
    import GraphDSL.Implicits._
    val source = Source(1 to 10)
    val sink = Sink.foreach(println)
    val bcast = builder.add(Broadcast[Int](2))
    val merge = builder.add(Merge[Int](2))
    val f1, f2, f3, f4 = Flow[Int].map(_ + 10)

    source -> f1 -> bcast -> f2 -> merge -> f4 -> sink
                    bcast -> f3 -> merge
    ClosedShape
}).run()
```
- `ClosedShape` indicates no open inputs or outputs. This means the graph will be runnable.

## Partial Graphs
```scala
val source: Source[Int,NotUsed] = Source.fromGraph(
  GraphDSL.create() {
    implicit builder: GraphDSL.Builder[NotUSed] =>
      import GraphDSL.Implicits._
      val source1, source2 = Source(1 to 10)
      val merge = builder.add(Merge[Int](2))

      source1 -> merge
      source2 -> merge

      SourceShape(merge.out)
  }
)
```
- Partial Graphs can be created in the shape of Linear Graph Elements (e.g. Source/Sink/Flow)

```scala
val dualPortFanIn = GraphDSL.create() {
  implicit builder: GraphDSL.Builder[NotUsed] =>
    val merge = builder.add(Merge[Int](2))
    UniformFanInShape[Int, Int](
      merge.out,
      merge.in(0),
      merge.in(1)
    )
}
```
- Partial Graphs can be created in the shape of Junctions (e.g. Fan In, Fan Out)

## Predefined Shapes
- Some predefined shapes exists to allow for easier graph construction.
- Linear Shapes
    - `SourceShape`, `SinkShape`, `FlowShape`
- Junction Shapes with the same input/output types
    - `UniformFanInShape`, `UniformFanOutShape`
- Junction Shapes with different input/output types
    - `FanInShape1, FanInShape2, .... FanInShape22`
    - `FanOutShape1, FanOutShape2, .... FanOutShape22`
    
## Custom Shapes
- Custom Shapes can be created beyond the built in ones.
- Custom shapes may have an arbitrary number of input or output ports.
- To define a custom shape, extend `akka.stream.Shape`

## Simplified Graph API
```scala
val source1, source2 = Source(1 to 10)
val sink1, sink2 - Sink.foreach(println)

val mergedSource: Source[Int, NotUsed] = 
    Source.combine(source1, source2)(Merge[Int](_))
val splitSink: Sink[Int, NotUsed] = 
    Sink.combine(sink1, sink2)(Broadcast[Int](_))

mergedSource.runWith(splitSink)
```
- A simpler API exists for cases where your graph needs are small.
- `Source.combine` - combine two or more Sources into a single Source using the provided Fan In Shape.
- `Sink.combine` - combine two or more Sinks into a single Sink using the provided Fan Out Shape.