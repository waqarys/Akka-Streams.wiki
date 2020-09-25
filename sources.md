# 2 Sources

![Source](images/source.png)
- A `Source` is a stage with a single output.
- Think of it as an input to a stream.
- Could be receiving data from a file, a database, a REST API, collection etc.
- Amount of data in a Source is not predetermined. It may be infinite.
- Defined as `Source[+Out, +Mat]`
    - `Out` defines the type of elements that the Source produces.
    -  `Mat` defines the type of the Materialized values.
    
## Demand in Sources
![Source Demand](images/source_demand.png)
- Sources receive demand from downstream
- A Source can push data downstream, as long as there is demand.
- If there is no demand, then the source is forbidden from pushing data.
- The source will have to deal with incoming data until demand resumes.

## Messages in Sources
- Sources respond to demand in an `onPull` handler.
- May also respond to `onDownstreamFinish`
- In response to an onPull request, the Source may:
    - `push` data downstream.
    - `complete` the stream with success.
    - `fail` the stream with an error.
    - Do nothing.
- This logic is implemented for a variety of different sources.

## Empty sources
```scala
val source: Source[String, NotUSed] = Source.empty[String]
```
- empty
    - Creates an empty Source of the specified type.
    - Always _complete_ the stream.
    
## Sources from single elements
```scala
val source: Source[String, NotUsed] = Source.single(
  "Hello World"
)

val source: Source[String, NotUSed] = Source.repeat(
  "Hello World"
)

val source: Source[String, Cancellable] = Source.tick(
  initialDelay = 1.second,
  interval = 5.seconds,
  tick = "Hello World"
)
```
- single
    - Create a Source with a single arbitrary element.
    - _Push_ a single element and then _complete_.
- repeat
    - Similar to Source.single but the same element is infinitely pushed whenever there is demand.
- tick
    - Similar to Source.repeat except the element is _pushed_ on a time schedule.
    - If there is no demand (i.e. backpressure), no tick will be _pushed_. That tick will be lost.
    
## Sources from Iterables
```scala
val source: Source[Int, NotUsed] = Source(1 to 10)
```
- Creates a Source from `collection.immutable.Iterable`.
- Elements are taken from the `Iterable` and _pushed_ downstream whenever there is demand.
- The stream is _completed_ if there is no more data in the `Iterable`

## Sources from Iterators
```scala
val source: Source[Int, NotUsed] = Source.fromIterator{
  () => Iterator.from(0)
}

val source: Source[Int, NotUsed] = Source.cycle{
  () => Iterator.range(1, 10)
}
```  
- fromIterator
    - Creates a source from iterator
    - The Iterator is created each time the Source is materialized.
    - _Pushes_ element from the iterator whenever there is _demand_
    - _Completes_ when `hasNext` returns false.
- cycle
    - Similar to fromIterator, but the iterator is infinitely repeated.
    - When `hasNext` returns false, the iterator is recreated and consumed again. 

## Stateful Sources
```scala
val countTo100: Source[Int, NotUsed] = Source.unfold(0){
  case value if value <= 100 => Some((value+1, value))
  case _ => None
}
```
- unfold 
    - Uses an initial value and a transformation function
    - The transformation function returns an Option of a tuple containing the value of next iteration, and the value to _push_
    - _Completes_ when the transformation function returns None
- unfoldAsync
    - Similar to unfold, but the function returns a Future of an Option 
    
## Sources from Actors
```scala
case class Message(value: String)
val source: Source[Message, ActorRef] = 
    Source.actorRef[Message](
      bufferSize = 10
      overflowStrategy = OverflowStrategy.dropNew  
    )
```
- actorRef
    - Creates a Source that is materialized as an ActorRef
    - Messages sent to the ActorRef will be _pushed_ to the stream or buffered until there is _demand_.
    - _Completes_ by sending the actor `akka.actor.Status.Success` or `akka.actor.PoisonPill`.
    - bufferSize - Determines the maximum capacity of the buffer.
    - overflowStrategy - Determines what to do if the buffer overflows

## Sources from File
```scala
val byteSource: Source[ByteString, Future[IOResult]] = 
    FileIO.fromPath(
      Paths.get("src/main/resources/logfile.txt"),
      chunkSize = 1024
    )
```
- FileIO.fromPath
    - Creates a Source of ByteString from a file using thread-pool backed dispatcher dedicated for FileIO
    - Pulls data from the file and _pushes_ it downstream whenever there is _demand_
    - _Completes_ when the end of the file is reached
    - Use the Framing API and a decoder to parse ByteStrings into lines of text 
    
## Sources from TCP connections
```scala
val connections: Source[IncomingCOnnection, Future[ServerBinding]] = 
      Tcp().bind("127.0.0.1", 8888)
```
- Tcp().bind
    - Create a source from TCP Connection
    - Each time a client connects, a new Connection will be emitted to the stream.
    - Connection can be processed by attaching a Flow to the Connection.
    
## Sources from Java streams
```scala
val source: Source[ByteString, Future[IOResult]] = 
      StreamConverters.fromInputStream{ () =>
        new FileInputStream("myFile.txt")
      }
```
- StreamConverters.fromInputStream
    - Creates a Source from Java Input Stream
    - Pulls data from the input stream and _pushes_ it downstream when there is demand.
    - _Completes_ if the input stream completes.
    - StreamConverters provide a variety of Sources that will allow interop with Java IO.
    
