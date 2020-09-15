# Akka Streams

- Akka Streams enables the consumption of streaming data, in a fully non-blocking, asynchronous manner. It allows us to consume that data while providing non-blocking backpressure to prevent mailbox overflows.

* [1 Introduction to Streams](streams_intro)
    - What are Streams
    - Use Cases for Streams
    - Reactive Streams
    - Backpressure
    - Linear Streams
    - Graphs
    - Materialization
* [2 Sources](sources)
    - Demand in Sources
    - Messages in Sources
    - Empty Sources
    - Sources from single elements
    - Sources from Iterables
    - Stateful Sources
    - Sources from Actors/files/TCP connections/Java Streams
* [3 Sinks](sinks)
    - Demand in Sinks
    - Messages in Sinks
    - Sinks that ignore elements
    - Sinks with no materialized value
    - Sinks that materialize a single element or all elements
    - Stateful Sinks with a materialized value
    - Sinks from Actors
    - Sinks to files or Java Steams
* [4 Flows](flows)
    - Demand in Flows
    - Messages in Flows
    - Flows to map elements/flatten elements/group elements
    - Stateful Flows
    - Flows to filter elements/limit elements by time/combine Sources/flatten Sources/buffer elements/log elements
    - Flows for slow consumers/producers
* [5 Runnable Graphs](runnable_graphs)
    - Building Runnable Graphs
    - Materialization
    - Materialized Values
    - Accessing Materialized Values
* [6 Fault Tolerance](fault_tolerance)
    - Custom Supervision
    - Attributes
    - Custom Supervision Per Stage
    - Recover
* [7 Graphs](graphs)
    - Junctions
    - Fan Out/In Junctions
    - Graph DSL
    - Closed Graphs
    - Partial Graphs
    - Predefined and Custom Shapes
    - Simplified Graph API
* [8 Fusing](fusing)
    - Operator Fusing
    - Buffers
    - Asynchronous boundaries