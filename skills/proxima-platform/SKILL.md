---
name: proxima-platform
description: Build applications and data pipelines using the Proxima Platform. Use when modeling entities and attributes in Proxima HOCON config, configuring serialization schemes (proto, json-proto, avro, schema-registry, primitives), mapping storage IO attribute families (Kafka, Pub/Sub, Cassandra, HBase, Bigtable, GCS, S3, HDFS, Parquet, Elasticsearch, JDBC, HTTP), generating typed Java Model classes, writing Direct/Beam/Flink data processing code, implementing Transformations or StorageFilters, using gRPC IngestServer/IngestClient, configuring ACID transactions, running Groovy Console/ProximaShell queries, or testing Proxima pipelines with inmem://.
---

# Proxima Platform — Application Development Skill

Use this skill when designing, implementing, configuring, or debugging **user applications** built on top of the Proxima Platform (`cz.o2.proxima`).

---

## 1. Core Mental Model

Proxima decouples business logic from physical storage drivers and execution engines using **stream-table duality**:

- **Entity**: A named domain object (`user`, `product`, `event`) identified by a string `key`.
- **Attribute**: A typed field on an entity:
  - **Scalar**: Single value per key (e.g., `details`).
  - **Wildcard**: Sorted map of `(suffix -> value)` per key, declared with trailing `.*` (e.g., `event.*` -> concrete instances `event.1700000000001`). Supports prefix scans and atomic `deleteWildcard`.
  - **Proxy**: Virtual attribute backed by another attribute on the same entity via `ElementWiseProxyTransform` (symmetric or asymmetric read/write).
- **`StreamElement`**: Immutable mutation event representing an upsert, single delete (`value == null`), or wildcard delete (`deleteWildcard == true`).
- **Attribute Family**: Maps a subset of an entity's attributes to a physical storage URI with `type: primary | replica` and `access` capabilities.
  - Every attribute must have **exactly one** writable `primary` family.
  - Any attribute with `replica` families must have a `commit-log` `primary` family.
- **Replication & Transformations**: `ReplicationController` asynchronously consumes primary commit logs with an isolated consumer group per replica family and per transformation, guaranteeing eventual consistency.
- **`Repository` & `DataOperator`**:
  - Initialize with `Repository.of(ConfigFactory.load().resolve())` (or `Repository.ofTest(...)` in tests).
  - Obtain an operator via `repo.getOrCreateOperator(DirectDataOperator.class)` or `repo.getOrCreateOperator(BeamDataOperator.class)`.
  - **Config package**: Proxima shades Lightbend Config under `cz.o2.proxima.typesafe.config.*` (`Config`, `ConfigFactory`).

---

## 2. Maven / Gradle Dependencies

Group ID: `cz.o2.proxima` (replace `VERSION` with your target Proxima release, e.g. `0.15.0`).

| Purpose | Artifact(s) |
| ------- | ----------- |
| Core model & `Repository` | `proxima-core` |
| Direct JVM access | `proxima-direct-core` (+ `proxima-direct-core` classifier `tests` in `testImplementation` for `inmem://`) |
| Apache Beam pipelines | `proxima-beam-core` (+ `proxima-beam-io-pubsub` for native Pub/Sub, `proxima-beam-core-testing` for `TestStreamStorage`) |
| Apache Flink sources (`@Experimental`) | `proxima-flink-core`, `proxima-flink-utils` |
| Serialization schemes | `proxima-scheme-proto` (`proto:`, `json-proto:`), `proxima-scheme-avro` (`avro:`), `proxima-scheme-confluent` (`schema-registry:`) |
| Storage IO connectors | `proxima-direct-io-kafka`, `proxima-direct-io-pubsub`, `proxima-direct-io-cassandra`, `proxima-direct-io-hbase`, `proxima-direct-io-bigtable`, `proxima-direct-io-gcloud-storage`, `proxima-direct-io-s3`, `proxima-direct-io-hadoop` / `proxima-direct-io-hdfs`, `proxima-direct-io-bulkfs-parquet`, `proxima-direct-io-elasticsearch`, `proxima-direct-io-jdbc`, `proxima-direct-io-http` |
| Code generator | `proxima-compiler-java-maven-plugin` (Maven), `proxima-compiler-java-cli` (Gradle/CLI), `proxima-direct-compiler-plugin` (optional Direct helpers) |
| gRPC gateway & replication | `proxima-ingest-server-grpc` (`IngestServer`, `ReplicationController`), `proxima-ingest-client` (`IngestClient`), `proxima-server-rpc-proto` |
| ACID transaction server | `proxima-direct-transaction-manager` (`TransactionManagerServer`) |
| Interactive Groovy console | `proxima-tools`, `proxima-beam-tools` |

---

## 3. Designing the HOCON Data Model (`reference.conf` / `application.conf`)

### Complete Structure

```hocon
entities {
  user {
    attributes {
      details { scheme: "proto:com.example.User$Details" }
      "event.*" { scheme: "proto:com.example.Event$BaseEvent" }
    }
  }

  # Entity inheritance
  user_archive {
    from: user
  }

  # Proxy attribute example
  proxied {
    attributes {
      "_raw.*" { scheme: bytes }
      "public.*" {
        proxy: "_raw.*"
        apply: com.example.MyProxyTransform
      }
    }
  }
}

attributeFamilies {
  user-commit-log {
    entity: user
    attributes: [ "*" ]
    storage: "kafka://broker1:9092/user-events"
    type: primary
    access: [ commit-log, state-commit-log, cached-view ]
    kafka.acks: "all"
  }

  user-random-access {
    entity: user
    attributes: [ "details" ]
    storage: "cassandra://cassandra:9042/app.users?primary=user_id"
    type: replica
    access: [ random-access, batch-snapshot ]
  }

  user-batch-archive {
    entity: user
    attributes: [ "*" ]
    storage: "gs://my-bucket/proxima/users"
    type: replica
    access: batch-updates
    format: parquet
    log-roll-interval: 3600000
  }
}

transformations {
  event-to-user-history {
    entity: event
    attributes: [ "data" ]
    using: com.example.EventToUserHistory
    # Optional: filter: com.example.MyFilter
    # Optional: disabled: true
  }
}
```

### Serialization Schemes Reference

| Scheme | Module | Java Type | Format / Notes |
| ------ | ------ | --------- | -------------- |
| `bytes` | `proxima-core` | `byte[]` | Raw bytes |
| `string` | `proxima-core` | `String` | UTF-8 |
| `integer` / `long` / `float` / `double` | `proxima-core` | Boxed primitive | Big-endian `ByteBuffer` |
| `json` | `proxima-core` | `String` | Raw UTF-8 JSON passthrough (`@Experimental`) |
| `java:<ClassName>` | `proxima-core` | `Serializable` | Java serialization (avoid in production) |
| `proto:<FQCN>` | `proxima-scheme-proto` | Protobuf `AbstractMessage` | Recommended; supports Parquet schemas & transactions |
| `json-proto:<FQCN>[?strictScheme=true]` | `proxima-scheme-proto` | Protobuf `AbstractMessage` | Stores UTF-8 JSON on wire, typed Protobuf in Java |
| `avro:<FQCN>` | `proxima-scheme-avro` | Avro `SpecificRecord` | Binary Avro |
| `schema-registry:<registryUrl>/<subject>` | `proxima-scheme-confluent` | Avro `SpecificRecord` | e.g. `schema-registry:http://schema-registry:8081/event` (**not** `confluent:`) |

### `access` Tags Reference
`commit-log`, `state-commit-log`, `random-access`, `list-primary-key`, `batch-updates`, `batch-snapshot`, `cached-view`, `read-only`, `write-only`.

### Storage URIs Reference

| Backend | URI Format | Supported Access | Key Config Options |
| ------- | ---------- | ---------------- | ------------------ |
| Kafka | `kafka://<brokers>/<topic>`<br>`kafka://<brokers>/?topicPattern=<regex>` (read-only) | `commit-log`, `state-commit-log`, `cached-view` | `kafka.*`, `partitioner`, `serializer-class`, `poll.interval`, `watermark.*` |
| GCP Pub/Sub | `gps://<project>/<topic>`<br>`gps-bulk://<project>/<topic>` | `commit-log` | **Not** `pubsub://`. `pubsub.subscription.auto-create`, `pubsub.subscription.ack-deadline`. No seek / no `stopAtCurrent`. |
| Cassandra | `cassandra://<seeds>/<ks>.<table>?primary=<pk>[&secondary=<ck>&data=<col>&reversed=true]` | `random-access`, `batch-snapshot`, `list-primary-key` | `cqlFactory`, `converter`, `consistency-level`, `datacenter`, `scanParallelism`, `username`, `password` |
| HBase | `hbase://<zk-quorum>/<table>?family=<cf>[&v=2]` | `random-access`, `batch-snapshot`, `list-primary-key` | Use `?v=2` when storing transactional attributes |
| Bigtable | `bigtable://<project>:<instance>/<table>?family=<cf>[&v=2]` | `random-access`, `batch-snapshot`, `list-primary-key` | Use `?v=2` when storing transactional attributes |
| GCS | `gs://<bucket>/<prefix>` | `batch-updates` (Bulk writer) | `format` (`binary`, `json`, `parquet`), `gzip`, `log-roll-interval`, `allowed-lateness-ms`, `storage-class` |
| S3 / MinIO | `s3://<bucket>/<prefix>` | `batch-updates` (Bulk writer) | Same blob options + `endpoint`, `path-style-access`, `region`, `signing-region`, `access-key`, `secret-key` |
| Hadoop / HDFS | `hdfs://<authority>/<path>`<br>`hadoop:<fs-uri>` (e.g. `hadoop:file:///tmp/data`) | `batch-updates` (Bulk writer) | `hadoop.format`, `hadoop.gzip`, `hadoop.log-roll-interval`, `hadoop.process-size.min`, `hadoop.allowed-lateness` |
| Elasticsearch (7.x / 8.x / 9.x) | `elasticsearch://<host1[:port],host2[:port]>/<index>` (or `elastic://`) | `write-only` (Bulk writer) | **Write-only sink** (no reader). `elasticsearch.scheme` (`http`/`https`), `op-type` (`index`/`create`), `pipeline`, `batch-size`, `bulk-size-mb`, `flush-interval-ms`, `concurrent-batch-requests`, `document-formatter`, `max-retries`, `retry-initial-delay-ms`, `retry-max-delay-ms`, auth (`username`/`password`, `api-key`, or `bearer-token`), TLS (`ca-cert-path` PEM or `truststore-*`/`keystore-*`) |
| JDBC | `jdbc://<standard-jdbc-url>` (e.g. `jdbc://jdbc:postgresql://host/db`) | `random-access`, `batch-snapshot` | Required: `sql.query-factory`, `sql.converter`. Optional: `sql.driver-class-name`, `sql.username`, `sql.password` |
| HTTP / WS / OpenTSDB | `http(s)://`, `ws(s)://`, `opentsdb://` | `http(s)`/`opentsdb`: write-only; `ws(s)`: `commit-log` | Custom `ConnFactory` |
| In-Memory (Tests) | `inmem:///<name>`, `inmem-bulk:///<name>` | All access types | `num-partitions` (requires `proxima-direct-core` `tests` jar) |

---

## 4. Generating & Using Type-Safe `Model` Classes

Always prefer generating a `Model` class over hardcoded entity/attribute strings.

- **Gradle**: Run `JavaExec` with `mainClass = 'cz.o2.proxima.generator.ModelGenerator'` and args `-t <outDir> -p <pkg> -c Model -f src/main/resources/reference.conf` (include scheme modules + proto/Avro classes on classpath).
- **Maven**: Use `cz.o2.proxima:proxima-compiler-java-maven-plugin` goal `compile` in `generate-sources` with `<outputDir>`, `<javaPackage>`, `<className>`, `<config>`.
- **CLI**: `java -cp proxima-compiler-java-cli.jar:<schemes+models> cz.o2.proxima.generator.ModelGenerator -p <pkg> -t <dir> -f <conf>`.

```java
Model model = Model.of(ConfigFactory.load().resolve());
Regular<UserDetails> detailsDesc = model.getUser().getDetailsDescriptor();
Wildcard<BaseEvent> eventDesc = model.getUser().getEventDescriptor();

// Build StreamElements cleanly
StreamElement upsert = detailsDesc.upsert("user-1", Instant.now(), userDetails);
StreamElement wildcardUpsert = eventDesc.upsert("user-1", "evt-123", System.currentTimeMillis(), baseEvent);
StreamElement deleteOne = detailsDesc.delete("user-1", System.currentTimeMillis());
StreamElement deleteAll = eventDesc.deleteWildcard("user-1", System.currentTimeMillis());

// Deserialize safely
Optional<UserDetails> parsed = detailsDesc.valueOf(element);
```

---

## 5. Application Code Recipes

### 5.1 Direct JVM Access (`DirectDataOperator`)

```java
Repository repo = Repository.of(ConfigFactory.load().resolve());
Model model = Model.wrap(repo);
DirectDataOperator direct = repo.getOrCreateOperator(DirectDataOperator.class);

// 1. Async write to primary family
OnlineAttributeWriter writer = direct.getWriter(model.getEvent().getDataDescriptor()).orElseThrow();
writer.write(element, (success, error) -> {
  if (!success) {
    log.error("Write failed", error);
  }
});

// 2. Observe commit log (consumer group load-balanced by observer name)
CommitLogReader commitLog = direct.getCommitLogReader(model.getEvent().getDataDescriptor()).orElseThrow();
ObserveHandle handle = commitLog.observe("my-service", Position.NEWEST, new CommitLogObserver() {
  @Override
  public boolean onNext(StreamElement el, OnNextContext ctx) {
    try {
      model.getEvent().getDataDescriptor().valueOf(el).ifPresent(this::handleEvent);
      ctx.confirm(); // MANDATORY: confirm (or nack/fail) every element!
    } catch (Throwable err) {
      ctx.fail(err);
    }
    return true; // false stops observation
  }

  @Override
  public boolean onError(Throwable error) {
    log.error("Stream error", error);
    return true; // true = retry
  }
});

// 3. Random access (get, wildcard scan, list keys)
RandomAccessReader ra = direct.getRandomAccess(model.getUser().getDetailsDescriptor()).orElseThrow();
Optional<KeyValue<UserDetails>> kv = ra.get("user-1", model.getUser().getDetailsDescriptor());

List<KeyValue<BaseEvent>> history = new ArrayList<>();
ra.scanWildcard("user-1", model.getUser().getEventDescriptor(), /* offset */ null, /* limit */ 50, history::add);

// 4. Cached view (over compacted state-commit-log with access: cached-view)
CachedView view = direct.getCachedView(model.getUser().getDetailsDescriptor()).orElseThrow();
view.assign(view.getPartitions()); // blocks until initial sync completes
Optional<KeyValue<UserDetails>> cached = view.get("user-1", model.getUser().getDetailsDescriptor());
```

### 5.2 Apache Beam Pipelines (`BeamDataOperator`)

```java
Repository repo = Repository.of(ConfigFactory.load().resolve());
Model model = Model.wrap(repo);
BeamDataOperator beam = repo.getOrCreateOperator(BeamDataOperator.class);

Pipeline p = Pipeline.create(options);

// Streaming commit-log source (coders for StreamElement/Descriptors auto-registered)
PCollection<StreamElement> events = beam.getStream(
    "ReadEvents", p, Position.OLDEST, /* stopAtCurrent */ false, /* useEventTime */ true,
    model.getEvent().getDataDescriptor());

// Historical batch updates (set asStream=true for watermarked streaming replay)
PCollection<StreamElement> batchUpdates = beam.getBatchUpdates(
    p, startStamp, endStamp, model.getEvent().getDataDescriptor());

// Point-in-time snapshot (reads batch-snapshot directly or auto-reduces batch-updates)
PCollection<StreamElement> snapshot = beam.getBatchSnapshot(
    p, model.getUser().getDetailsDescriptor());

// Write outputs back to Proxima — ALWAYS pass repo.asFactory()
outputElements.apply(ProximaIO.write(repo.asFactory()));

p.run().waitUntilFinish();
```

Useful Beam utilities in `cz.o2.proxima.beam.core`:
- `ProximaPipelineOptions`: `--proximaIOWriteFinalizeTimeoutMs`, `--proximaIOMaxPendingWrites`, `--proximaIOTransactionWriteWeight`, `--startBatchReadDelayMs`.
- `PCollectionTools.reduceAsSnapshot(name, updates)` — compacts updates preserving latest element timestamp.
- Transforms: `AssignEventTime`, `ExtractKeyToKv`, `StreamElementFilter`, `FilterLatecomers`, `CalendarWindows`, `WatermarkShift`, `RetractPCollection` / `RetractJoin`.

### 5.3 Apache Flink Sources (`proxima-flink-core`, `@Experimental`)

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.enableCheckpointing(30_000L);

CommitLogSourceFunction<StreamElement> source = new CommitLogSourceFunction<>(
    repo.asFactory(),
    Collections.singletonList(model.getEvent().getDataDescriptor()),
    ResultExtractor.identity()); // or ResultExtractor.parsed()

DataStream<StreamElement> stream = env.addSource(
    source, "proxima-events", TypeInformation.of(StreamElement.class));
```
For bounded batch reads with checkpointed partition offset tracking, use `BatchLogSourceFunction`. For full-featured Flink batch/streaming jobs with sinks, prefer `BeamDataOperator` running on Beam's `FlinkRunner`.

### 5.4 Transformations & Filters (Executed by `ReplicationController`)

```java
public class EventToUserHistory implements ElementWiseTransformation {
  private EntityDescriptor user;
  private AttributeDescriptor<BaseEvent> userEvent;

  @Override
  public void setup(Repository repo, Map<String, Object> cfg) {
    user = repo.getEntity("user");
    userEvent = user.getAttribute("event.*");
  }

  @Override
  public int apply(StreamElement input, Collector<StreamElement> collector) {
    if (input.isDelete()) {
      return 0;
    }
    Optional<BaseEvent> parsed = input.getParsed();
    if (parsed.isEmpty()) {
      return 0;
    }
    collector.collect(StreamElement.upsert(
        user, userEvent, input.getUuid(), parsed.get().getUserId(),
        userEvent.toAttributePrefix() + input.getStamp(), input.getStamp(), input.getValue()));
    return 1; // MUST equal exact count of elements emitted to collector
  }
}
```
If your transformation needs random-access lookups via `DirectDataOperator`, implement `DirectElementWiseTransform` instead.

### 5.5 gRPC Gateway (`IngestServer` & `IngestClient`)

- **Run server**: `java -cp app.jar cz.o2.proxima.direct.server.IngestServer [config.conf]` (default port `4001`, configured via `ingest.server.port`).
- **Run replication**: `java -cp app.jar cz.o2.proxima.direct.server.ReplicationController [config.conf]`.
- **Services in `rpc.proto`** (`cz.o2.proxima.direct.server.rpc.proto.service`):
  - `IngestService`: `ingest`, `ingestSingle`, `ingestBulk`, `commit`
  - `RetrieveService`: `get`, `listAttributes`, `multifetch`, `begin`, `scan`
- **Java client (`proxima-ingest-client`)**:
```java
try (IngestClient client = IngestClient.create("localhost", 4001)) {
  client.ingest("user-1", "user", "details", ByteString.copyFrom(bytes), status -> { /* check 200 */ });
  Rpc.GetResponse resp = client.get("user", "user-1", "details");
}
```

### 5.6 ACID Transactions

1. Mark attributes with `transactional: all` and `manager: <tx-family>` (plus `_transaction` families for `request.*`, `response.*`, `state` with `[commit-log, state-commit-log, cached-view]`, and `commit`).
2. Append `?v=2` to HBase/Bigtable URIs so `sequentialId` is stored.
3. Run `TransactionManagerServer` (`proxima-direct-transaction-manager`) alongside `ReplicationController`.
4. Wrap reads and writes in a retry loop catching `TransactionRejectedException`:
```java
while (true) {
  try (Transaction tx = writer.transactional().begin()) {
    List<KeyValue<?>> kvs = new ArrayList<>();
    reader.scanWildcard(key, wildcardDesc, kvs::add);
    tx.update(KeyAttributes.ofWildcardQueryElements(entity, key, wildcardDesc, kvs));

    StreamElement out = targetDesc.upsert(key, 1L, computeResult(kvs));
    CompletableFuture<Pair<Boolean, Throwable>> done = new CompletableFuture<>();
    tx.commitWrite(Collections.singletonList(out), (ok, err) -> done.complete(Pair.of(ok, err)));

    Pair<Boolean, Throwable> res = done.join();
    if (!res.getFirst()) {
      if (res.getSecond() instanceof TransactionRejectedException) {
        continue; // conflict detected, retry
      }
      throw new IllegalStateException(res.getSecond());
    }
    break;
  }
}
```

### 5.7 Interactive Groovy Console & `ProximaShell`

Launch `cz.o2.proxima.tools.groovy.Console` (interactive) or `cz.o2.proxima.tools.groovy.ProximaShell <script.groovy>` (batch scripts) with Beam runner args (`--runner=DirectRunner` or `RUNNER=org.apache.beam.runners.flink.FlinkRunner`):

```groovy
env.user.details.get("alice")?.parsed
env.event.data.stream().map { "${it.key}: ${it.parsed.get()}" }.print()
env.user.details.batchSnapshot().persistIntoTargetFamily(env, "user-random-access")
```

---

## 6. Testing User Applications

1. Add `cz.o2.proxima:proxima-direct-core:VERSION:tests` to test dependencies to unlock `inmem://` and `inmem-bulk://`.
2. Override production storage URIs with `inmem:///<unique-name>` in `src/test/resources/application.conf` (HOCON merges over `reference.conf`).
3. Create `Repository.ofTest(config)` (or `Model.ofTest(config)`).
4. For Beam pipeline tests, use `DirectRunner` and `beam.getStream(p, Position.OLDEST, /* stopAtCurrent */ true, true, attr)` so the commit log terminates cleanly after processing pre-populated test events, then assert outputs via `direct.getRandomAccess(...)`.
5. Call `repo.drop()` or use distinct `inmem://` URIs per test so tests stay isolated.

---

## 7. Common Pitfalls Checklist

- **Wrong operator factory method**: Use `repo.getOrCreateOperator(...)` (not `getOrCreateDataOperator`).
- **Wrong Config import**: Import `cz.o2.proxima.typesafe.config.Config` / `ConfigFactory` (not `com.typesafe.config.*`).
- **Stalled consumers**: Every `CommitLogObserver.onNext` must call `context.confirm()`, `context.nack()`, or `context.fail(Throwable)`—including for ignored/unparseable records.
- **Serialization errors in Beam/Flink**: Never serialize `Repository`, `DirectDataOperator`, or writers in a `DoFn`/`SourceFunction`; pass `repo.asFactory()` and initialize in `@Setup`/`open()`.
- **URI & scheme traps**:
  - Pub/Sub uses `gps://` / `gps-bulk://` (not `pubsub://`).
  - Confluent Schema Registry uses `schema-registry:<url>/<subject>` (not `confluent:`).
  - JDBC requires the `jdbc://` prefix before the JDBC URL (`jdbc://jdbc:postgresql://...`).
  - Elasticsearch (`elastic://` / `elasticsearch://`) is **write-only**.
  - HBase and Bigtable require `?v=2` for ACID transactions.
- **gRPC service names & port**: `IngestServer` listens on port **`4001`** by default and exposes `IngestService` + `RetrieveService` (not `ProximaService`).
- **Transformation return value**: `ElementWiseTransformation.apply(...)` must return the exact count of `collector.collect(...)` calls; returning a mismatched number causes hangs or premature offset commits.
