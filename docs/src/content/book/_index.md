---
title: "Documentation"
---

# Proxima Platform Documentation

The [Proxima Platform](https://github.com/datadrivencz/proxima-platform) is an abstraction layer for _data storage, retrieval, and manipulation_ across heterogeneous storage backends (both batch and streaming) and data processing frameworks.

## Chapters

- [Data model]({{< relref "/book/datamodel" >}}) — entities, attributes, proxy attributes, `StreamElement`, and stream-table duality
- [Serialization schemes]({{< relref "/book/schemes" >}}) — value serializers for primitives, Protobuf, Avro, Confluent Schema Registry, and custom formats
- [Storages]({{< relref "/book/storages" >}}) — storage types, attribute family mappings, access flags, filters, partitioners, and watermarks
- [Supported IO modules]({{< relref "/book/supported-io" >}}) — URI formats and configuration reference for all built-in storage connectors
- [Replication]({{< relref "/book/replication" >}}) — eventual consistency via `ReplicationController` and multi-cluster replication
- [Transformations]({{< relref "/book/transformations" >}}) — deriving new attributes from incoming updates
- [Code generator]({{< relref "/book/generator" >}}) — compile-time type-safe Java `Model` generation (Maven, Gradle, CLI)
- [Data operators]({{< relref "/book/operators" >}}) — accessing data via [Direct]({{< relref "/book/operators/direct" >}}), [Apache Beam]({{< relref "/book/operators/beam" >}}), or [Apache Flink]({{< relref "/book/operators/flink" >}})
- [RPC server & client]({{< relref "/book/rpc" >}}) — gRPC ingestion and retrieval gateway for Java and non-JVM clients
- [ACID transactions]({{< relref "/book/transactions" >}}) — serializable transactions across attributes and storages
- [Tools & console]({{< relref "/book/tools" >}}) — interactive Groovy REPL and batch/streaming script execution

## Initializing a `Repository`

Every Proxima application starts with a configuration file written in [HOCON](https://github.com/lightbend/config) syntax describing entities, attribute families, transformations, and optional replications or transaction managers. Note that Proxima shades Lightbend Config under the `cz.o2.proxima.typesafe.config` package to prevent classpath conflicts with frameworks such as Apache Flink or Spark.

```java
import cz.o2.proxima.core.repository.Repository;
import cz.o2.proxima.typesafe.config.Config;
import cz.o2.proxima.typesafe.config.ConfigFactory;

// Load reference.conf and application.conf from classpath
Config config = ConfigFactory.load().resolve();

// Create a validated production Repository
Repository repository = Repository.of(config);
```

### Validation Modes and Testing

In production (`Repository.of(config)`), Proxima runs all validations (`Validate.ALL`):

| Validation Flag | Description |
| --------------- | ----------- |
| `FAMILIES` | Ensures every attribute has an associated primary attribute family. |
| `ACCESSES` | Validates that configured `access` tags match the capabilities of the underlying IO accessor. |
| `SERIALIZERS` | Validates that every attribute's scheme resolves to a usable `ValueSerializer`. |
| `ALL` | Enables `FAMILIES`, `ACCESSES`, and `SERIALIZERS` (default). |
| `NONE` | Disables all validations (useful for partial configs or schema inspection tools). |

You can also restrict validations in HOCON using the top-level `validations` list (e.g., `validations: [ "ACCESSES", "SERIALIZERS" ]`), or construct a test repository with `Repository.ofTest`:

```java
// Disables static repository caching and skips FAMILIES validation by default
Repository testRepo = Repository.ofTest(
    ConfigFactory.load("test-reference.conf").resolve());

// Or explicitly choose validations
Repository customRepo = Repository.ofTest(config, Repository.Validate.ALL);
```

When passing a repository into distributed frameworks (such as Apache Beam `DoFn`s or Apache Flink `SourceFunction`s), convert it into a serializable [`RepositoryFactory`](https://datadrivencz.github.io/proxima-platform/apidocs/cz/o2/proxima/core/repository/RepositoryFactory.html) via `repository.asFactory()`.

The `Repository` then serves as the entry point to obtain one or more [data operators]({{< relref "/book/operators" >}}) to read, write, and transform your data.
