# Fusion

## Operator Fusion
- Crossing asynchronous boundaries can be an expensive operation.
- By default, Akka Streams "fuses" all processing stages into a single synchronous stage.
- Requires an element to be processed fully before the next element starts.
- This can be disabled by setting `akka.stream.materializer.auto-fusing=off`

## Buffers
![Buffer](images/buffer.png)
- Stages often make use of a small buffer.
- Buffers are not present when a stage is fused.
- The buffers can result in different behaviour in your system.
- Adding an asynchronous boundary will introduce the buffer.

## Asynchronous boundaries
```scala
Source(1 to 10).async.runForeach(println)
```
- A single synchronous stage may not be sufficient or performant.
- Asynchronous boundaries can be added to any stage using the ".async" option.
- This disables fusing for that stage.
- Allows for parallel processing of stages.
- Async boundaries create overhead in the form of:
    - Actors
    - Mailboxes 
    - Buffers
- **Caution**: Introducing asynchrony is not a magic bullet.
Depending on the performance characteristics of your stages it may provide little or no benefit.
Understanding your implementation is the key.