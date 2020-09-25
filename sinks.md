# Sinks

![Sink](images/sink.png)
- A sink is a stage with a single input.
- You can think of it as the output of the stream.
- Could be writing data to a file, database, REST API, collection etc.
- Sinks create backpressure by controlling Demand.
- defined as `Sink[+In, +Mat]`
    - `In` defines the type of elements the Sink consumes
    - `Mat` defines the type of the materialized value.
    
## Demand in Sinks
![Sink](images/sink_demand.png)
- Sinks send Demand upstream.
- A Sink should only send Demand when it is ready to receive more data.
- If a sink cannot keep up with the incoming data, demand will stop and the data flow will cease.

## Messages in Sinks
- Sinks respond to a new data in an `onPush` handler.
- May also respond to `onUpstreamFinish` or `onUpstreamFailure`.
- In response to an `onPush` request, the Sink may:
    - request new data from upstream using `pull`
    - `grab` any data that has already been pushed
    - `cancel` the stream causing it to terminate
- This logic is implemented for a variety of different sinks.

## Sinks that ignore elements
```scala
val ignore: Sink[Any, Future[Done]] = Sink.ignore
``` 
- ignore
    - _Pulls_ all elements in the stream and discards them without processing.
    - Quiz: Why is there no Type Parameter for ignore ?
    
## Sinks with no materialized values
```scala
val sink: Sink[Int, Future[Done]] = 
    Sink.foreach[Int](i => println(s"Value: $i"))
``` 
- foreach
    - _Pulls_ elements from the stream and executes a block of code on each.
    - Executed purely for side effects.
    - No value is returned.
    
## Sinks that materialize a single element
```scala
val head: Sink[Int, Future[Int]] = Sink.head[Int]
val last: Sink[Int, Future[Int]] = Sink.last[Int]

val headOption: Sink[Int, Future[Option[Int]]] = Sink.headOption[Int]
val lastOption: Sink[Int, Future[Option[Int]]] = Sink.lastOption[Int]
```
- head/last
    - _Pulls_ until it finds the first or last element in the stream and materializes it.
    - Fails with `NoSuchElementException` if the stream is empty.
- headOption/lastOption
    - Similar to head/last except it returns None if the stream is empty.
    
## Sinks that materialize all elements
```scala
val toSeq: Sink[Int, Future[Seq[Int]]] = Sink.seq[Int]
```
- seq
    - _Pulls_ all elements in the stream and populates a sequence.
    - Materializes the sequence through a Future that completes when the stream completes. 
    
## Stateful Sinks with a materialized value
```scala
val foldSum: Sink[Int, Future[Int]] = 
    Sink.fold[Int, Int](0) {
      case (sum, elem) => sum + elem
    }

val reduceSum: Sink[Int, Future[Int]] = 
    Sink.reduce[Int] {
      case (sum, elem) => sum + elem
    }
``` 
- fold
    - _Pull_ the elements of the stream and Fold them into a single element.
    - Requires an initial value for the first iteration.
    - The result of the fold is encapsulated in the materialized value.
- reduce
    - Similar to fold
    - The first element is used as the initial value.
    
## Sinks from Actors
```scala
case object PrintSum
val sumActor = system.actorOf(Props(
  new Actor with ActorLogging{
    private var sum = 0
    override def receive: Receive = {
      case value: Int => sum += value
      case PrintSum => log.info(sum.toString)
    }  
  }
))

val computeSum: Sink[Int, NotUsed] = 
    Sink.actorRef[Int](sumActor, onCompleteMessage = PrintSum)
```
- actorRef
    - _Pulls_ all elements in the stream and sends them to a provided ActorRef
    - When the stream completes it will send the `onCompleteMessage` to the actor
    - No backpressure mechanism is provided. Beware of mailbox overflow.
    - `actorRefWithAck` can provide backpressure.
    
## Sinks to files
```scala
val writeToFile: Sink[ByteString, Future[IOResult]] = 
    FileIO.toPath(Paths.get("myfile.txt"))
```
- FileIO.toPath
    - _Pulls_ `ByteString` from upstream and write them to a file.
    
## Sinks to Java streams
```scala
val writeToJavaStream: Sink[ByteString, Future[IOResult]] = 
    StreamConverters.fromOutputStream(() => 
      new FileOutputStream("myfile,txt"))
```
- StreamConverters.fromOutputStream
    - Creates a Sink from a Java OutputStream
    - _Pulls_ `ByteString` from upstream and writes them to the `OutputStream`
    - `StreamConverters` provide a variety of Sinks that will allow interop with Java IO. 