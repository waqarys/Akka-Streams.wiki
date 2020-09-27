# Fault Tolerance
```scala
implicit val materializer = ActorMAterializer(
  ActorMaterializerSettings(system)
      .withSupervsionStrategy(decider)
)
```
- Similar to Actors, exceptions in streams can be handled using a configurable supervision strategy.
- The default strategy is to stop all processing of the stream.
- The default strategy can be overridden on the materializer.

## Custom Supervision
```scala
val decider: Supervision.Decider = {
  case _: MyException => Supervision.Resume
  case _ => Supervision.Stop
}
```
- Decider is a Function from Throwable to Supervision.Directive
- Available Directives are:
    - Stop - Stream is terminated with an error.
    - Resume - Failing element is dropped and the stream continues.
    - Restart - The element is dropped and the stream continues after restarting the stage.
     Any state accumulated by that stage will be cleared.
     
## Attributes
```scala
Source(1 to 10)
    .withAttributes(ActorAttributes.dispatcher("myDispatcher"))
    .runForeach(println)
```
- Attributes of a stage can be tuned using the "withAttributes" method.
- Allows you to customize aspects of the stage like:
    - Dispatcher
    - Buffer Sizes
    - Log Levels
    - Supervision
    
## Custom Supervision Per Stage
```scala
val decider: Supervision.Decider = {
  case _: ArithmeticException => Supervision.Resume
  case _ => Supervision.Stop
}

val possibleDivisionByZero = 
    Flow[Int].map(i => 100/i)
      .withAttributes(
        ActorAttributes.supervisionStrategy(decider)
      )
```
- Attributes can be used to customize supervision per stage.
- Allows you to supply a supervision strategy that will apply only to the stage.

## Recover
```scala
val recoverWithZero: Flow[Int, Int, NotUsed] = 
    Flow[Int].recover {
      case _: ArithmeticException => 0
    }
```
- Sometimes when a failure occurs, it may be desirable to terminate the stream immediately with a specific value.
- The recover takes a `PartialFunction[Throwable, T]`. 
It will terminate the stream gracefully passing the resulting value as the final value in the stream.