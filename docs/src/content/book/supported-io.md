---
headless: false
draft: false
title: "Supported IO Modules"
---

# Supported IO Modules

Proxima decouples storage configuration from storage drivers via `ServiceLoader`-discovered [`DataAccessorFactory`](https://datadrivencz.github.io/proxima-platform/apidocs/cz/o2/proxima/direct/core/DataAccessorFactory.html) plugins. To enable a storage backend, add its Maven/Gradle dependency to your application classpath and configure an attribute family with the matching URI scheme.

## Overview Matrix

| Backend | Gradle/Maven Artifact | URI Scheme(s) | Commit Log | Random Access | Batch Read | Cached View | Writer |
| ------- | --------------------- | ------------- | :--------: | :-----------: | :--------: | :---------: | ------ |
| Apache Kafka | `proxima-direct-io-kafka` | `kafka://` | Yes | — | — | Yes | Online |
| Google Cloud Pub/Sub | `proxima-direct-io-pubsub` | `gps://`, `gps-bulk://` | Yes | — | — | — | Online / Bulk |
| Apache Cassandra | `proxima-direct-io-cassandra` | `cassandra://` | — | Yes | Yes (snapshot) | — | Online |
| Apache HBase | `proxima-direct-io-hbase` | `hbase://` | — | Yes | Yes (snapshot) | — | Online |
| Google Cloud Bigtable | `proxima-direct-io-bigtable` | `bigtable://` | — | Yes | Yes (snapshot) | — | Online |
| Google Cloud Storage | `proxima-direct-io-gcloud-storage` | `gs://` | — | — | Yes (updates) | — | Bulk |
| Amazon S3 / MinIO | `proxima-direct-io-s3` | `s3://` | — | — | Yes (updates) | — | Bulk |
| Hadoop / HDFS | `proxima-direct-io-hadoop` / `proxima-direct-io-hdfs` | `hdfs://`, `hadoop:<uri>` | — | — | Yes (updates) | — | Bulk |
| Elasticsearch (7.x / 8.x / 9.x) | `proxima-direct-io-elasticsearch` | `elastic://`, `elasticsearch://` | — | — | — | — | Bulk (write-only) |
| JDBC (SQL) | `proxima-direct-io-jdbc` | `jdbc://<jdbc-url>` | — | Yes | Yes | — | Online |
| HTTP / WebSocket / OpenTSDB | `proxima-direct-io-http` | `http(s)://`, `ws(s)://`, `opentsdb://` | `ws(s)` | — | — | — | Online (`http(s)`, `opentsdb`) |
| Stdout (Debug) | `proxima-direct-core` | `stdout://` | — | — | — | — | Online (write-only) |
| In-Memory (Testing) | `proxima-direct-core` (`tests` classifier) | `inmem://`, `inmem-bulk://` | Yes | Yes | Yes | Yes | Online / Bulk |

---

## Streaming Commit Logs

### Apache Kafka

- **Module:** `cz.o2.proxima:proxima-direct-io-kafka`
- **URI Format:**
  - Single topic: `kafka://<broker1:9092,broker2:9092>/<topic-name>`
  - Regex subscription (must be `read-only`): `kafka://<brokers>/?topicPattern=<regex>`
- **Capabilities:** `commit-log`, `state-commit-log`, `cached-view` (on log-compacted topics), `OnlineAttributeWriter`.

**Key Configuration Options:**

| Property | Default | Description |
| -------- | ------- | ----------- |
| `kafka.*` | — | Passed directly to Kafka `Producer`/`Consumer` `Properties` (e.g., `kafka.security.protocol`, `kafka.compression.type`, `kafka.acks`). |
| `partitioner` | `KeyPartitioner` | Class implementing `Partitioner`. |
| `serializer-class` | `KafkaStreamElementSerializer` | Custom `ElementSerializer` for non-Proxima Kafka topics (built-ins include `ValueAsBytesSerializer` and `ValueAsStringSerializer`). |
| `poll.interval` | `100` | Consumer `poll()` interval in ms. |
| `bytes-per-sec-max` | `Long.MAX_VALUE` | Optional consumer throughput throttle in bytes/sec. |
| `commit.auto-interval-ms` | `Long.MAX_VALUE` | Periodic auto-commit interval in ms. |
| `assignment-timeout-ms` | `10000` | Timeout waiting for consumer group partition assignment. |
| `watermark.*` | — | Custom watermark estimator and idle policy configuration. |

```hocon
event-commit-log {
  entity: event
  attributes: [ "*" ]
  storage: "kafka://kafka1:9092,kafka2:9092/proxima_events"
  type: primary
  access: commit-log
  kafka.security.protocol: "PLAINTEXT"
  kafka.acks: "all"
  poll.interval: 100
}
```

### Google Cloud Pub/Sub

- **Module:** `cz.o2.proxima:proxima-direct-io-pubsub` (and native Beam connector `cz.o2.proxima:proxima-beam-io-pubsub`)
- **URI Format:**
  - Standard online commit log: `gps://<gcp-project-id>/<topic-name>`
  - Bulk batched mode: `gps-bulk://<gcp-project-id>/<topic-name>`
- **Capabilities:** `commit-log`, `OnlineAttributeWriter` (`gps://`), `BulkAttributeWriter` (`gps-bulk://`).
- **Limitations:** Pub/Sub does not support seeking to arbitrary historical offsets or `stopAtCurrent` bounded consumption.

**Key Configuration Options:**

| Property | Default | Description |
| -------- | ------- | ----------- |
| `pubsub.subscription.auto-create` | `true` | Automatically create a Pub/Sub subscription for each observer name. |
| `pubsub.subscription.ack-deadline` | `600` | Subscription ack deadline in seconds. |
| `pubsub.deadline-max-ms` | `600000` | Maximum consumer ack extension deadline in ms. |

```hocon
event-pubsub-log {
  entity: event
  attributes: [ "*" ]
  storage: "gps://my-gcp-project/proxima-events"
  type: primary
  access: commit-log
  pubsub {
    subscription {
      auto-create = true
      ack-deadline = 600
    }
    deadline-max-ms = 60000
  }
}
```

---

## Random-Access & Wide-Column Stores

### Apache Cassandra

- **Module:** `cz.o2.proxima:proxima-direct-io-cassandra`
- **URI Format:** `cassandra://<seed1:9042,seed2:9042>/<keyspace>.<table>?primary=<pkCol>[&secondary=<ckCol>&data=<valCol>&reversed=true]`
- **Capabilities:** `random-access`, `batch-snapshot`, `list-primary-key`, `OnlineAttributeWriter`.

**Key Configuration Options:**

| Property | Default | Description |
| -------- | ------- | ----------- |
| `cqlFactory` | `DefaultCqlFactory` | Custom `CqlFactory` mapping `StreamElement`s to CQL statements. |
| `converter` | `StringConverter.getDefault()` | `StringConverter` converting wildcard suffixes to/from native CQL clustering column types (e.g., `DateToLongConverter`). |
| `consistency-level` | `QUORUM` | Cassandra `ConsistencyLevel` for reads and writes. |
| `datacenter` | `datacenter1` | Local datacenter name for the DataStax 4.x driver. |
| `scanParallelism` | `max(2, cores)` | Parallel token-range splits for `batch-snapshot` scans (must be `>= 2`). |
| `username` / `password` | — | Optional Cassandra credentials. |

```hocon
user-random-access {
  entity: user
  attributes: [ "details", "preferences" ]
  storage: "cassandra://cassandra:9042/proxima.users?primary=user"
  type: replica
  access: [ random-access, batch-snapshot ]
  consistency-level: LOCAL_QUORUM
  datacenter: dc1
}
```

### Apache HBase

- **Module:** `cz.o2.proxima:proxima-direct-io-hbase`
- **URI Format:** `hbase://<zookeeper-quorum>/<table>?family=<column-family>[&v=2]`
- **Capabilities:** `random-access`, `batch-snapshot`, `list-primary-key`, `OnlineAttributeWriter`.
- **Serialization Version (`v`):**
  - `v=1` (default): Stores raw attribute bytes directly in the HBase cell.
  - `v=2`: Wraps cell data in a Protobuf envelope preserving metadata such as `sequentialId`. **`v=2` is required when using [ACID transactions]({{< relref "/book/transactions" >}}) on HBase.**

```hocon
user-event-history {
  entity: user
  attributes: [ "event.*" ]
  storage: "hbase://zk1:2181,zk2:2181/user_events?family=u&v=2"
  type: replica
  access: [ random-access, list-primary-key, batch-snapshot ]
}
```

### Google Cloud Bigtable

- **Module:** `cz.o2.proxima:proxima-direct-io-bigtable`
- **URI Format:** `bigtable://<project-id>:<instance-id>/<table>?family=<column-family>[&v=2]`
- **Capabilities:** Uses HBase 2.x Bigtable client bindings; supports `random-access`, `batch-snapshot`, `list-primary-key`, `OnlineAttributeWriter`, and `?v=2` for ACID transactions.

```hocon
user-bigtable {
  entity: user
  attributes: [ "*" ]
  storage: "bigtable://my-gcp-project:my-bt-instance/users?family=cf&v=2"
  type: replica
  access: [ random-access, batch-snapshot ]
}
```

### JDBC (Relational Databases)

- **Module:** `cz.o2.proxima:proxima-direct-io-jdbc`
- **URI Format:** `jdbc://<standard-jdbc-url>` (Proxima strips the leading `jdbc://` prefix before handing the URL to HikariCP, e.g., `jdbc://jdbc:postgresql://localhost:5432/mydb`).
- **Capabilities:** `random-access`, `batch-snapshot`, `OnlineAttributeWriter`.

**Required & Optional Configuration:**

| Property | Required | Description |
| -------- | :------: | ----------- |
| `sql.query-factory` | Yes | Implementation of `SqlStatementFactory` (built-in: `RowAsJsonLogReaderStatementFactory` for reading rows as JSON). |
| `sql.converter` | Yes | Implementation of `Converter` (built-in: `RowAsJsonConverter`). |
| `sql.driver-class-name` | Optional | JDBC driver class name. |
| `sql.username` / `sql.password` | Optional | Database credentials. |

---

## Batch & Blob File Stores

GCS, S3, and Hadoop/HDFS share the `proxima-direct-io-bulkfs` framework, which buffers incoming updates by event-time window and writes immutable files in configurable formats (`binary`, `json`, or `parquet`).

### Bulk File Formats & Parquet

Configure `format` (or `hadoop.format` for Hadoop/HDFS) to select how `StreamElement`s are encoded in batch files:

| Format Value | Description | Extra Module Required |
| ------------ | ----------- | --------------------- |
| `binary` (default) | Proxima Protobuf-based binary blob format (`BinaryBlobFormat`). Supports `gzip: true`. | Built into `proxima-direct-io-bulkfs` |
| `json` | Newline-delimited JSON using each attribute's `asJsonValue` / `fromJsonValue`. Supports `gzip: true`. | Built into `proxima-direct-io-bulkfs` |
| `parquet` | Apache Parquet columnar files (`ParquetFileFormat`) storing `key`, `uuid`, `attribute`, `attribute_prefix`, `timestamp`, `operation`, plus typed value columns derived from `SchemaDescriptors`. | `cz.o2.proxima:proxima-direct-io-bulkfs-parquet` |
| `<Custom FQCN>` | Any custom class implementing `cz.o2.proxima.direct.io.bulkfs.FileFormat`. | User module |

Parquet-specific properties: `parquet.compression`, `parquet.page.size` (default 8 MiB), `parquet.values.name.prefix` (avoids column name collisions with Proxima metadata columns).

### Google Cloud Storage (GCS)

- **Module:** `cz.o2.proxima:proxima-direct-io-gcloud-storage`
- **URI Format:** `gs://<bucket-name>/<prefix-path>`
- **Capabilities:** `batch-updates`, `BulkAttributeWriter`.

**Key Configuration Options:** `format`, `gzip`, `log-roll-interval` (default `3600000` ms), `allowed-lateness-ms` (default `300000` ms), `partition.size` (default 100 MiB), `partition.max-blobs`, `partition.max-time-span-ms`, `storage-class` (default `STANDARD`), `tmp.dir`, `initial-retry-delay-ms`, `max-retry-delay-ms`.

```hocon
event-gcs-archive {
  entity: event
  attributes: [ "*" ]
  storage: "gs://my-datalake-bucket/proxima/events"
  type: replica
  access: batch-updates
  format: parquet
  log-roll-interval: 3600000
  allowed-lateness-ms: 300000
  storage-class: NEARLINE
}
```

### Amazon S3 / MinIO

- **Module:** `cz.o2.proxima:proxima-direct-io-s3`
- **URI Format:** `s3://<bucket-name>/<prefix-path>`
- **Capabilities:** `batch-updates`, `BulkAttributeWriter`.
- **Key Configuration Options:** All shared blob options above (`format`, `gzip`, `log-roll-interval`, `allowed-lateness-ms`, `partition.*`, `tmp.dir`), plus S3 client settings: `access-key`, `secret-key`, `region`, `endpoint`, `signing-region`, `path-style-access` (set `true` for MinIO), `ssl-enabled`, `max-connections`, `connection-timeout-ms`.

```hocon
event-s3-archive {
  entity: event
  attributes: [ "*" ]
  storage: "s3://my-bucket/proxima/events"
  type: replica
  access: batch-updates
  format: binary
  gzip: true
  endpoint: "http://minio:9000"
  path-style-access: true
  signing-region: "us-east-1"
}
```

### Apache Hadoop / HDFS

- **Module:** `cz.o2.proxima:proxima-direct-io-hadoop` (or `cz.o2.proxima:proxima-direct-io-hdfs` convenience wrapper)
- **URI Format:**
  - HDFS: `hdfs://<namenode-authority>/<path>`
  - Any Hadoop `FileSystem` (including local disk): `hadoop:<target-fs-uri>` (for example, `hadoop:file:///var/data/proxima/events`)
- **Capabilities:** `batch-updates`, `BulkAttributeWriter`.
- **Key Configuration Options:** `hadoop.log-roll-interval` (default 1 hour), `hadoop.format` (`binary`, `json`, `parquet`), `hadoop.gzip`, `hadoop.process-size.min` (default 100 MiB), `hadoop.allowed-lateness`, `hadoop.tmp.fs`.

---

## Export Sinks, HTTP & Debug Storages

### Elasticsearch

- **Module:** `cz.o2.proxima:proxima-direct-io-elasticsearch`
- **Compatibility:** Supports **Elasticsearch 7.x, 8.x, and 9.x** (via a lightweight version-agnostic HTTP/1.1 `_bulk` NDJSON client with no shaded Elasticsearch client dependencies).
- **URI Format:** `elasticsearch://<host1[:port],host2[:port]>/<index-or-data-stream>` or `elastic://<host1[:port],host2[:port]>/<index-or-data-stream>` (default port `9200`; multiple comma-separated hosts are load-balanced round-robin with automatic failover).
- **Capabilities:** **Write-only** (`write-only`, `BulkAttributeWriter` with internal bulk batching, round-robin failover, exponential backoff retries on transient `429`/`502`/`503`/`504` and transport errors, and selective retry of retryable partial bulk failures). Ideal as a replicated search index or data stream populated by `ReplicationController`.

**Configuration Options (all prefixed with `elasticsearch.`):**

| Property | Default | Description |
| -------- | ------- | ----------- |
| `elasticsearch.scheme` | `http` | Transport scheme: `http` or `https`. |
| `elasticsearch.op-type` | `index` | Bulk write operation for upserts: `index` (standard upsert) or `create` (append-only, required for Elasticsearch 8.x/9.x data streams). Returning `null`/empty from `DocumentFormatter.toKey(...)` omits `_id` so Elasticsearch auto-generates IDs. |
| `elasticsearch.pipeline` | — | Optional Elasticsearch ingest pipeline name passed via `POST /_bulk?pipeline=...`. |
| `elasticsearch.batch-size` | `100` | Maximum number of buffered operations before flushing a bulk request. |
| `elasticsearch.bulk-size-mb` | `10` | Maximum buffered NDJSON payload size in MiB before flushing a bulk request. |
| `elasticsearch.flush-interval-ms` | `0` | Periodic flush interval in ms (`0` disables scheduled flushes). |
| `elasticsearch.concurrent-batch-requests` | `1` | Maximum concurrent in-flight bulk HTTP requests (`0` executes synchronously on the writer thread; `>= 1` bounds async concurrency). |
| `elasticsearch.document-formatter` | `DocumentFormatter.Default` | Fully qualified class name implementing `cz.o2.proxima.direct.io.elasticsearch.DocumentFormatter`. |
| `elasticsearch.connect-timeout-ms` | `5000` | TCP/TLS connection timeout in ms. |
| `elasticsearch.socket-timeout-ms` | `60000` | Per-request HTTP response timeout in ms. |
| `elasticsearch.connection-request-timeout-ms` | `10000` | Retained for backwards configuration compatibility. |
| `elasticsearch.max-retries` | `3` | Maximum retry attempts on connection errors, HTTP `429`/`502`/`503`/`504`, and retryable per-item `429`/`503` partial bulk failures (failing over across configured hosts on each retry). |
| `elasticsearch.retry-initial-delay-ms` | `100` | Initial exponential backoff delay in ms before the first retry. |
| `elasticsearch.retry-max-delay-ms` | `10000` | Maximum exponential backoff delay cap in ms. |
| `elasticsearch.username` / `elasticsearch.password` | — | HTTP Basic authentication credentials (both required when using Basic auth; mutually exclusive with `api-key` and `bearer-token`). |
| `elasticsearch.api-key` | — | Base64-encoded Elasticsearch API key sent via `Authorization: ApiKey <value>` (mutually exclusive with Basic and Bearer auth). |
| `elasticsearch.bearer-token` | — | Service account / JWT / OIDC bearer token sent via `Authorization: Bearer <value>` (mutually exclusive with Basic and API key auth). |
| `elasticsearch.ca-cert-path` | — | Path to a PEM-encoded X.509 CA certificate (such as Elasticsearch 8/9's `http_ca.crt`) used when `scheme: https` (mutually exclusive with `truststore-path`). |
| `elasticsearch.truststore-path` / `elasticsearch.truststore-password` / `elasticsearch.truststore-type` | — / — / `keystore-type` | Custom truststore file, password, and type (`PKCS12` or `JKS`) for `https` (mutually exclusive with `ca-cert-path`). |
| `elasticsearch.keystore-path` / `elasticsearch.keystore-password` / `elasticsearch.keystore-type` | — / — / `PKCS12` | Client certificate keystore for mutual TLS (`mTLS`) over `https`. |

```hocon
event-elasticsearch-replica {
  entity: event
  attributes: [ "*" ]
  storage: "elasticsearch://es-node1:9200,es-node2:9200/proxima-events"
  type: replica
  access: write-only
  elasticsearch {
    scheme: "https"
    api-key: ${ELASTIC_API_KEY}
    ca-cert-path: "/etc/elasticsearch/certs/http_ca.crt"
    op-type: "create"
    pipeline: "proxima-ingest"
    batch-size: 500
    bulk-size-mb: 5
    flush-interval-ms: 2000
    concurrent-batch-requests: 2
    max-retries: 3
    retry-initial-delay-ms: 100
    retry-max-delay-ms: 10000
  }
}
```

### HTTP, WebSocket & OpenTSDB

- **Module:** `cz.o2.proxima:proxima-direct-io-http`
- **URI Schemes:**
  - `http://` / `https://` — write-only HTTP push via `HttpWriter` (customize request formatting via `ConnFactory`).
  - `ws://` / `wss://` — read-only WebSocket streaming source via `WebsocketReader` (`commit-log`).
  - `opentsdb://` — write-only OpenTSDB metrics sink via `OpenTsdbWriter`.

### Testing & Debugging Storages

- **`inmem://` and `inmem-bulk://`** (included in `cz.o2.proxima:proxima-direct-core` test JAR, classifier `tests`): Full in-memory implementation of commit log, random access, cached view, and batch readers/writers. Supports `num-partitions` config. Essential for fast unit and end-to-end tests without external infrastructure!
- **`stdout://`** (built into `cz.o2.proxima:proxima-direct-core`): Write-only sink that prints incoming writes to standard output for local debugging.

## Implementing a Custom IO Module

To integrate a custom storage backend with `DirectDataOperator`:

1. Implement [`DataAccessorFactory`](https://datadrivencz.github.io/proxima-platform/apidocs/cz/o2/proxima/direct/core/DataAccessorFactory.html) and annotate it with `@AutoService(DataAccessorFactory.class)` (or register it in `META-INF/services/cz.o2.proxima.direct.core.DataAccessorFactory`).
2. Return `Accept.ACCEPT` in `accepts(URI)` for your custom URI scheme.
3. Return a [`DataAccessor`](https://datadrivencz.github.io/proxima-platform/apidocs/cz/o2/proxima/direct/core/DataAccessor.html) implementing whichever accessors your backend supports (`getWriter`, `getCommitLogReader`, `getRandomAccessReader`, `getBatchLogReader`, `getCachedView`).

```java
@AutoService(DataAccessorFactory.class)
public class MyStorageFactory implements DataAccessorFactory {
  private static final long serialVersionUID = 1L;

  @Override
  public Accept accepts(URI uri) {
    return "mystore".equals(uri.getScheme()) ? Accept.ACCEPT : Accept.REJECT;
  }

  @Override
  public DataAccessor createAccessor(
      DirectDataOperator operator, AttributeFamilyDescriptor family) {
    return new MyDataAccessor(family.getEntity(), family.getStorageUri(), family.getCfg());
  }
}
```
