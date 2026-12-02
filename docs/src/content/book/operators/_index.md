---
headless: false
draft: false
title: "Data Operators"
---

# Data Operators

A **Data Operator** bridges the logical [Data model]({{< relref "/book/datamodel" >}}) and [attribute families]({{< relref "/book/storages#mapping-attributes-to-storages-attributefamilies" >}}) to a concrete execution environment or data processing framework.

Proxima currently provides three operator/connector integrations:

| Operator / Module | Artifact | Target Environment | Capabilities |
| ----------------- | -------- | ------------------ | ------------ |
| [Direct Data Operator]({{< relref "/book/operators/direct" >}}) | `proxima-direct-core` | Single-JVM / microservices / `IngestServer` / `ReplicationController` | Online & bulk writers, `CommitLogReader`, `RandomAccessReader`, `BatchLogReader`, `CachedView`, ACID transactions |
| [Beam Data Operator]({{< relref "/book/operators/beam" >}}) | `proxima-beam-core` | Apache Beam pipelines (Direct, Flink, Spark, Dataflow runners) | `PCollection` sources (`getStream`, `getBatchUpdates`, `getBatchSnapshot`), `ProximaIO` sink, schema coders, retractable joins |
| [Flink Connector]({{< relref "/book/operators/flink" >}}) | `proxima-flink-core` (`@Experimental`) | Native Apache Flink `DataStream` jobs | Checkpointed `CommitLogSourceFunction` and `BatchLogSourceFunction`, plus `FlinkGlobalWatermarkTracker` (`proxima-flink-utils`) |

## Instantiating a `DataOperator`

`DataOperator` implementations (`DirectDataOperator`, `BeamDataOperator`) are discovered via Java's `ServiceLoader` (`DataOperatorFactory`) and instantiated through [`Repository.getOrCreateOperator`](https://datadrivencz.github.io/proxima-platform/apidocs/cz/o2/proxima/core/repository/Repository.html#getOrCreateOperator(java.lang.Class,cz.o2.proxima.core.functional.Consumer...)):

```java
Repository repo = Repository.of(ConfigFactory.load().resolve());

// Check availability at runtime (optional)
boolean hasDirect = repo.hasOperator("direct");
boolean hasBeam = repo.hasOperator("beam");

// Create or retrieve cached operator instance
DirectDataOperator direct = repo.getOrCreateOperator(DirectDataOperator.class);
```

Make sure the corresponding operator module (`proxima-direct-core`, `proxima-beam-core`, etc.) and the required IO modules (`proxima-direct-io-kafka`, `proxima-direct-io-cassandra`, etc.) are on your application's classpath or JPMS module path.

Remember to call `operator.close()` during application shutdown to release thread pools, network connections, and consumer handles cleanly.
