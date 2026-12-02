# AGENTS.md — Contributing to Proxima Platform

This file guides AI coding agents working **inside** the `proxima-platform` repository.
For downstream application developers building **with** Proxima Platform, see [`skills/proxima-platform/SKILL.md`](skills/proxima-platform/SKILL.md).

---

## 1. Repository & Gradle Module Map

Root project: `platform-parent` (`settings.gradle`, `build.gradle`, `buildSrc/src/main/groovy/cz.o2.proxima.java-conventions.gradle`).

| Directory | Gradle Project(s) | Responsibility |
| --------- | ----------------- | -------------- |
| `core/` | `:proxima-core` | `Repository`, `ConfigRepository`, `EntityDescriptor`, `AttributeDescriptor`, `StreamElement`, `AccessType`, built-in schemes (`bytes`, `string`, `integer`, `long`, `float`, `double`, `json`, `java:`), `Partitioner`, `StorageFilter`, `Transformation`, `WatermarkEstimator`, core transaction types. |
| `direct/core/` | `:proxima-direct-core` | `DirectDataOperator`, `OnlineAttributeWriter`, `BulkAttributeWriter`, `CommitLogReader`, `RandomAccessReader`, `BatchLogReader`, `CachedView`, `StdoutStorage`, transactional managers. Test JAR (`tests` classifier) contains `inmem://` and `inmem-bulk://`. |
| `direct/io-*` | `:proxima-direct-io-{kafka,pubsub,cassandra,hbase,hbase-bindings,bigtable,gcloud-storage,s3,hadoop,hdfs,blob,bulkfs,bulkfs-parquet,elasticsearch,jdbc,http}` | `DataAccessorFactory` storage connectors loaded via `ServiceLoader`. Note `io-elasticsearch` and `io-pubsub` have `shade/` + `module/` subprojects. |
| `direct/ingest-server/` | `:proxima-ingest-server-grpc` | `IngestServer` (gRPC `IngestService` + `RetrieveService`, default port `4001`) and `ReplicationController`. |
| `direct/ingest-client/` | `:proxima-ingest-client` | `IngestClient` — async bulk-batching gRPC writer and synchronous retriever. |
| `direct/transaction-manager/` | `:proxima-direct-transaction-manager` | `TransactionManagerServer` (active/standby serializable ACID coordinator). |
| `direct/compiler/` | `:proxima-direct-compiler-plugin` | `OperatorGeneratorFactory` adding `DirectDataOperator` helpers to generated `Model`. |
| `direct/core-testing/` | `:proxima-direct-core-testing` | Compiled model tests and `Book.java` verifying direct documentation code snippets. |
| `beam/core/` | `:proxima-beam-core` | `BeamDataOperator`, `ProximaIO`, `ProximaPipelineOptions`, `PCollectionTools`, Beam coders, transforms, and retractable joins (`RetractPCollection`, `RetractJoin`). |
| `beam/io-pubsub/` | `:proxima-beam-io-pubsub` | Native Beam Pub/Sub `DataAccessorFactory`. |
| `beam/core-testing/` | `:proxima-beam-core-testing` | `TestStreamStorage` and `Book.java` verifying Beam documentation snippets. |
| `beam/tools/` | `:proxima-beam-tools` | `BeamStreamProvider` executing Groovy console/shell streams as Beam pipelines. |
| `flink/core/` | `:proxima-flink-core` | `@Experimental` Flink `CommitLogSourceFunction`, `BatchLogSourceFunction`, `ResultExtractor`. |
| `flink/utils/` | `:proxima-flink-utils` | `FlinkGlobalWatermarkTracker`. |
| `scheme/` | `:proxima-scheme-{proto,avro,confluent,proto-testing}` | `ValueSerializerFactory` implementations for `proto:`, `json-proto:`, `avro:`, `schema-registry:`. |
| `compiler/` | `:proxima-compiler-java-{lib,cli,maven-plugin}` | `ModelGenerator` compiling HOCON configs into Java `Model` classes. |
| `rpc/` | `:proxima-server-rpc-proto` | `rpc.proto` defining gRPC `IngestService` and `RetrieveService`. |
| `tools/` | `:proxima-tools` | Groovy REPL `Console`, `ProximaShell`, dynamic `Environment` template (`class-entitydesc.ftlh`). |
| `io/` | `:proxima-io-{pubsub,serialization}` | Shared protobuf wire formats (`PubSub.proto`, `serialization.proto`). |
| `utils-zookeeper/` | `:proxima-utils-zookeeper` | `ZKGlobalWatermarkTracker`. |
| `vendor/` | `:proxima-vendor`, `:proxima-config` | Shaded third-party packages (Guava, Gson, Lightbend Config). Only included when `-Pvendor` is passed. |
| `example/` | `:example-{proto,model,ingest-server,tools}`, `example/pyclient` | Reference e-commerce app, Gradle `generateModel` setup, k8s manifests, Python gRPC client. |
| `docs/src/` | `:proxima-docs` | Hugo documentation site (`book` theme). |

---

## 2. Build, Test & Verification Commands

- **Java compatibility**: Java 11 (`java.sourceCompatibility = JavaVersion.VERSION_11`).
- **Key dependency versions** (defined in `buildSrc/src/main/groovy/cz.o2.proxima.java-conventions.gradle`): Beam `2.78.0`, Flink `1.20.1`, gRPC `1.83.0`, Protobuf `4.33.6`, Groovy `4.0.30`, Lombok `1.18.34`, AutoService `1.1.1`.

```bash
# Run unit tests for a single module
./gradlew :proxima-core:test
./gradlew :proxima-direct-core:test --tests "*DirectDataOperatorTest"

# Run full check (compile, spotless, errorprone, tests)
./gradlew check

# Apply code formatting and Apache 2.0 license headers (also runs automatically before compileJava)
./gradlew spotlessApply

# Verify no banned dependencies leak onto runtimeClasspath
./gradlew verifyDependencies

# Build aggregated Javadocs (runs delombok first)
./gradlew javadocAggregate

# Build vendored artifacts locally (only if touching vendor/)
./gradlew :proxima-vendor:publishToMavenLocal :proxima-config:publishToMavenLocal -Pvendor
```

---

## 3. Mandatory Codebase Conventions

### 3.1 Vendored & Banned Imports
1. **Guava**: Import `cz.o2.proxima.internal.com.google.common.*` — **never** `com.google.common.*` in core/direct/beam/flink modules.
2. **Typesafe / Lightbend Config**: Import `cz.o2.proxima.typesafe.config.*` — **never** `com.typesafe.config.*`.
3. **Nullability annotations**: Use `jakarta.annotation.Nullable` — **never** `javax.annotation.Nullable`.
4. **`verifyDependencies` enforcement**: The Gradle task `verifyDependencies` fails if any jar matching `j2objc-annotations`, `javax.annotation`, or `checkerframework` leaks onto `runtimeClasspath` (outside `intoShadow`).

### 3.2 Formatting, Licenses & Static Analysis
- **Spotless** (`compileJava` depends on `spotlessApply`):
  - Java: `google-java-format` `1.17.0`, unused imports removed, trailing whitespace trimmed, newline at EOF, Apache 2.0 license header (`Copyright 2017-$YEAR O2 Czech Republic, a.s.`). Excludes `**/generated/**`.
  - Misc (`*.gradle`, `*.md`, `.gitignore`): 2-space indent, trimmed trailing whitespace, newline at EOF.
- **ErrorProne**: Enabled on every `JavaCompile` task (excluding `**/generated/**`). Fix all ErrorProne errors cleanly rather than suppressing unnecessarily.
- **Lombok**: Used extensively (`@Slf4j`, `@Getter`, `@Value`, `@AllArgsConstructor`, etc.). Ensure delombok / `javadocAggregate` compatibility on public APIs.

### 3.3 SPI, Serialization & JPMS
- Register SPI providers with `@AutoService(<Interface>.class)` (`DataOperatorFactory`, `DataAccessorFactory`, `ValueSerializerFactory`, `OperatorGeneratorFactory`, `StreamProvider`).
- `DataAccessor`, `DataAccessorFactory`, `ValueSerializer`, `ValueSerializerFactory`, `StorageFilter`, `Partitioner`, and `Transformation` implementations must be `Serializable` (mark clients/sessions/executors `transient` and initialize lazily).
- Maintain clean package boundaries for JPMS (`module-info.java` in `:proxima-core` / `:proxima-direct-core`; `Automatic-Module-Name` derived from `project.description` for other modules).

### 3.4 Testing Conventions
- Root `build.gradle` configures `test { forkEvery 1 }` and `--add-opens` JVM flags.
- Use `Repository.ofTest(config)` (disables static repository caching and skips `Validate.FAMILIES`).
- Use `inmem://` and `inmem-bulk://` URIs (from `:proxima-direct-core` `testsJar`) with unique URI paths per test or call `repo.drop()` so in-memory state does not leak across test cases.
- When updating user-facing Java examples in `docs/src/content/book/operators/`, keep `direct/core-testing/src/test/java/cz/o2/proxima/direct/Book.java` and `beam/core-testing/src/test/java/cz/o2/proxima/beam/storage/Book.java` aligned where appropriate.

---

## 4. Documentation Maintenance

- Hugo book documentation lives in `docs/src/content/` with sidebar navigation in `docs/src/content/menu/index.md` and site config in `docs/src/config.yaml`.
- Use Hugo `{{< relref "/book/..." >}}` for internal links (never `localhost:1313`) and `{{< param "proxima.version" >}}` for released version references.
- Whenever public user-facing APIs, HOCON keys, URI schemes, or modules change, update both `docs/src/content/` and [`skills/proxima-platform/SKILL.md`](skills/proxima-platform/SKILL.md).
