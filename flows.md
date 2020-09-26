# Flows

![Flow](images/flow.png)
- A flow is a graph stage with a single input and single output.
- Used to move data from a Source into a Sink, manipulating that data in some way (transforming, filtering etc)
- A flow acts as both a Source and a Sink, obeying the rules for both.
- Defined as `Flow[-In, +Out, +Mat]`
    - `In` defines the type of the elements that the Flow consumes.
    - `Out` defines the type of the elements that the Flow produces.
    - `Mat` defines the type of the materialized value.
    
## Demand in Flows
![Flow Demand](images/flow_demand.png)
- A flow receives demand from the downstream and propagates it upstream.
- Like a Source, if there is no downstream demand, the flow must stop.
- Flows can propagate backpressure upstream by reducing or stopping demand.
- Alternatively Flows can drop data, buffer data etc.

## Messages in Flows
- A Flow is both a Consumer and Producer
- It uses the message flow of both Source and Sink.
- It may respond to both `onPush` and `onPull`.
- It responds with the same messages as Source and Sink.

## Flows to map elements
```scala
val double: Flow[Int, Int, NotUsed] = 
    Flow[Int].map(_ * 2)

val double = Flow[Int].mapAsync(parallelism = 4){ i =>
  Future { i * 2 }
}
``` 
- map
    - Transforms the stream by applying the given function to each element.
- mapAsync
    - Accepts a function that returns a future but still guarantees ordering.
    - parallelism defines the amount of parallelism to use when resolving the futures.
- mapAsyncUnordered
    - Accepts a function that returns a future and does not guarantee ordering.
    
## Flows to flatten elements
```scala
val words: Flow[String, String, NotUsed] = 
    Flow[String].mapConcat(str => str.split(""\\s).toVector)
```   
- mapConcat
    - Transforms data into a collection that is "flattened" into the stream.
    - Similar to a flatMap on a Collection.
    
## Flows to group elements
```scala
val groupOf10s: Flow[Int, Seq[Int], NotUSed] = Flow[Int].grouped(10)

val slidingWindowOf10: Flow[Int, Seq[Int], NotUsed] = Flow[Int].sliding(10, step = 1)
```
- grouped
    - Groups elements in the stream into fixed size batches
- sliding
    - Creates a sliding window over the elements in the stream

## Stateful Flows
```scala
val computeSum: Flow[Int, Int, NotUsed] = 
    Flow[Int].fold(0) {
      case (sum, value) => sum + value
    }

val accumulate: Flow[Int, Int, NotUsed] = 
    Flow[Int].scan(0) {
      case (accumulator, value) => accumulator + value
    } 
```
- fold
    - Allows a stateful transformation by passing previous state into the next iteration
    - Fold will only emit the result when the upstream completes.
- scan
    - Allows for stateful transformations by passing previous state into the next iteration.
    - Unlike fold, scan will emit each new computed result.
    
## Flows to filter elements
```scala
val oddNumbers: Flow[Int, Int, NotUsed] = Flow[Int].filter(_ % 2 == 1)

val evenNumbers: Flow[Int, Int, NotUsed] = 
  Flow[Int].collect{
    case x if x % 2 == 0 => x
  }
```
- filter
    - Filter elements in/out of the stream
- collect
    - Apply a partial function to elements in the stream.
    - Matched elements are transformed by the function.
    - Unmatched elements are dropped.
    
## Flows to limit elements by time
```scala
val oneSecondOfData: Flow[Int, Int, NotUsed] = Flow[Int].takeWithin(1.second)

val skipOneSecondOfData: Flow[Int, Int, NotUsed] = Flow[Int].dropWithin(1.second)

val groupBySecond: Flow[Int, Seq[Int], NotUsed] = Flow[Int].groupedWithin(10, 1.second)
```
- takeWithin
    - Take elements from the stream for the given duration, then terminate.
- dropWithin
    - Drop data for the specified period of time, then proceed with the rest.
- groupedWithin
    - Group Elements by the given number or the time period, whichever comes first.
    
## Flows to combine Sources
```scala
val zipWithIndex: Flow[String, (String, Int), NotUsed] = 
    Flow[String].zip {
      Source.fromIterator(() => Iterator.from(0))
    }
```
- zip
    - Combine the incoming events as a tuple of both values.
    
## Flows to flatten Sources
```scala
val double: Flow[Int, Int, NotUsed] = 
    Flow[Int].flatMapConcat(i => Source(Iterable(i, i)))

val double: Flow[Int, Int, NotUsed] =
    Flow[Int].flatMapMerge(
      breadth = 2,
      i => Source(Iterable(i, i))
    )
```
- flatMapConcat
    - Similar to mapConcat, but operates on Sources, rather than Iterables.
    - Transforms data into a collection that is "flattened" int the stream.
      Substreams are consumed in sequence which preserves ordering.
- flatMapMerge
    - Like mapConcat, but Substreams are consumed simultaneously.
      Order therefore is not guaranteed.
    - Breadth indicates how many substream to consume at a time.
    
## Flows to buffer elements
```scala
val flow: Flow[Int, Int, NotUsed] = 
    Flow[Int].buffer(100, OverflowStrategy.backpressure)
```
- buffer
    - Buffers incoming elements in order to smooth out inconsistencies in flow rate.
    - Includes various overflow strategies including:
        - backpressure - Applies normal backpressure when the buffer is full.
        - dropHead - Drops the oldest element in the buffer to make room for new elements.
        - dropTail -  Drops the newest element in the buffer to make room for new elements.
        - dropNew - Drops the new element leaving the buffer unchanged.
        - dropBuffer - Drops all elements in the buffer to make room for new elements.
        - fail - Stream completes with a failure.
        
## Flows for slow consumers/producers
- expand
    - extrapolates additional values from the incoming elements to fill gaps when the consumer is faster than the producer.
- batch
    - groups elements into a batch to be consumed downstream if the producer is faster than the consumer.
- conflate
    - creates a summary of multiple elements to be consumed downstream if the producer is faster than the consumer.
    
## Flows to log elements
```scala
implicit val loggingAdapter = system.log
val log: Flow[Int, Int, NotUsed] = Flow[Int].log("name")
``` 
- log
    - Write the elements in the stream to a log while passing them to the next stage.
    - A provided name is included in each log statement.
    - Optionally, an extract function can be provided that can extract information from the element to be logged.
    - Requires an implicit logging adapter.
    - By default, elements are logged on debug level, but can be configured using `withAttributes`.
    
## Convenience methods on Source
```scala
Source(1 to 10).map(_ * 2)
``` 
- For convenience, the transformations available in a Flow are also available on a Source.
- Methods such as `map`, `filter` etc can be called directly on the source.
- This applies the appropriate Flow to that Source returning a new Source.