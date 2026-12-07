/*
 * Copyright 2017-2026 O2 Czech Republic, a.s.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package cz.o2.proxima.direct.io.elasticsearch;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import cz.o2.proxima.core.repository.EntityAwareAttributeDescriptor.Regular;
import cz.o2.proxima.core.repository.EntityAwareAttributeDescriptor.Wildcard;
import cz.o2.proxima.core.repository.EntityDescriptor;
import cz.o2.proxima.core.repository.Repository;
import cz.o2.proxima.core.storage.StreamElement;
import cz.o2.proxima.core.util.ExceptionUtils;
import cz.o2.proxima.core.util.Optionals;
import cz.o2.proxima.core.util.Pair;
import cz.o2.proxima.core.util.TestUtils;
import cz.o2.proxima.direct.core.CommitCallback;
import cz.o2.proxima.direct.core.DirectDataOperator;
import cz.o2.proxima.direct.io.elasticsearch.ElasticsearchBulkClient.BulkAction;
import cz.o2.proxima.direct.io.elasticsearch.ElasticsearchWriter.BulkWriter;
import cz.o2.proxima.direct.io.elasticsearch.ElasticsearchWriter.OrderedCommitTracker;
import cz.o2.proxima.internal.com.google.gson.JsonObject;
import cz.o2.proxima.internal.com.google.gson.JsonParser;
import cz.o2.proxima.typesafe.config.ConfigFactory;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class ElasticsearchWriterTest {

  private final Repository repo = Repository.ofTest(ConfigFactory.load("test-es.conf").resolve());
  private final DirectDataOperator direct = repo.getOrCreateOperator(DirectDataOperator.class);
  private final EntityDescriptor gateway = repo.getEntity("gateway");
  private final Regular<Float> metric = Regular.of(gateway, gateway.getAttribute("metric"));
  private final Wildcard<String> event = Wildcard.of(gateway, gateway.getAttribute("event.*"));

  @Test
  void testAsFactorySerializable() {
    ElasticsearchStorage storage = new ElasticsearchStorage();
    ElasticsearchAccessor accessor =
        storage.createAccessor(direct, repo.getFamilyByName("gateway-to-es"));
    try (ElasticsearchWriter writer =
        (ElasticsearchWriter) Optionals.get(accessor.getWriter(direct.getContext()))) {
      assertDoesNotThrow(
          () -> TestUtils.deserializeObject(TestUtils.serializeObject(writer.asFactory())));
      try (var recreated = writer.asFactory().apply(repo)) {
        assertEquals(writer.getUri(), recreated.getUri());
      }
    }
  }

  @Test
  void testWriterSimple() {
    ElasticsearchStorage storage = new ElasticsearchStorage();
    ElasticsearchAccessor accessor =
        storage.createAccessor(direct, repo.getFamilyByName("gateway-to-es"));
    try (ElasticsearchWriter writer =
        (ElasticsearchWriter) Optionals.get(accessor.getWriter(direct.getContext()))) {
      StreamElement element = metric.upsert("key", System.currentTimeMillis(), 1.0f);
      String json = writer.toJson(element);
      JsonObject obj = JsonParser.parseString(json).getAsJsonObject();
      assertEquals("key", obj.get("key").getAsString());
      assertEquals("gateway", obj.get("entity").getAsString());
      assertEquals("metric", obj.get("attribute").getAsString());
      assertTrue(obj.has("timestamp"));
      assertTrue(obj.has("updated_at"));
      assertTrue(obj.has("uuid"));
      assertEquals(1.0f, obj.get("data").getAsFloat(), 0.0001);
      assertEquals("key:metric", writer.toEsKey(element));
      assertEquals(accessor.getUri(), writer.getUri());

      BulkWriter oldWriter = writer.writer;
      writer.rollback();
      assertNotSame(oldWriter, writer.writer);

      element = metric.delete("key", System.currentTimeMillis());
      json = writer.toJson(element);
      obj = JsonParser.parseString(json).getAsJsonObject();
      assertEquals("key", obj.get("key").getAsString());
      assertEquals("gateway", obj.get("entity").getAsString());
      assertEquals("metric", obj.get("attribute").getAsString());
      assertTrue(obj.has("timestamp"));
      assertTrue(obj.has("updated_at"));
      assertTrue(obj.has("uuid"));
      assertEquals("key:metric", writer.toEsKey(element));
    }
  }

  @Test
  @Timeout(5)
  void testBulkWrite() throws InterruptedException {
    ElasticsearchStorage storage = new ElasticsearchStorage();
    ElasticsearchAccessor accessor =
        storage.createAccessor(direct, repo.getFamilyByName("gateway-to-es"));
    List<BulkAction> actions = new ArrayList<>();
    try (ElasticsearchWriter writer =
        new ElasticsearchWriter(accessor) {
          @Override
          BulkWriter createBulkWriter(ElasticsearchAccessor accessor) {
            return new BulkWriter() {
              @Override
              public void add(BulkAction action, CommitCallback commit) {
                actions.add(action);
                commit.commit(true, null);
              }

              @Override
              public void skip(CommitCallback commit) {
                commit.commit(true, null);
              }

              @Override
              public void abort() {}

              @Override
              public void close() {}
            };
          }
        }) {
      long now = System.currentTimeMillis();
      StreamElement element = metric.upsert("key", now, 1.0f);
      BlockingQueue<Pair<Boolean, Throwable>> res = new ArrayBlockingQueue<>(1);
      writer.write(
          element, now, (succ, exc) -> ExceptionUtils.unchecked(() -> res.put(Pair.of(succ, exc))));
      Pair<Boolean, Throwable> taken = res.take();
      assertTrue(taken.getFirst());
      assertNull(taken.getSecond());
      assertEquals(1, actions.size());
      assertEquals(BulkAction.Kind.INDEX, actions.get(0).getKind());
      JsonObject json = JsonParser.parseString(actions.get(0).getDocumentJson()).getAsJsonObject();
      assertEquals(1.0f, json.get("data").getAsFloat(), 0.001);
      assertEquals("my_index", actions.get(0).getIndex());
      assertEquals("key:metric", actions.get(0).getId());
    }
  }

  @Test
  @Timeout(5)
  void testBulkDelete() throws InterruptedException {
    ElasticsearchStorage storage = new ElasticsearchStorage();
    ElasticsearchAccessor accessor =
        storage.createAccessor(direct, repo.getFamilyByName("gateway-to-es"));
    List<BulkAction> actions = new ArrayList<>();
    try (ElasticsearchWriter writer =
        new ElasticsearchWriter(accessor) {
          @Override
          BulkWriter createBulkWriter(ElasticsearchAccessor accessor) {
            return new BulkWriter() {
              @Override
              public void add(BulkAction action, CommitCallback commit) {
                actions.add(action);
                commit.commit(true, null);
              }

              @Override
              public void skip(CommitCallback commit) {
                commit.commit(true, null);
              }

              @Override
              public void abort() {}

              @Override
              public void close() {}
            };
          }
        }) {
      long now = System.currentTimeMillis();
      StreamElement element = metric.delete("key", now);
      BlockingQueue<Pair<Boolean, Throwable>> res = new ArrayBlockingQueue<>(1);
      writer.write(
          element, now, (succ, exc) -> ExceptionUtils.unchecked(() -> res.put(Pair.of(succ, exc))));
      Pair<Boolean, Throwable> taken = res.take();
      assertTrue(taken.getFirst());
      assertNull(taken.getSecond());
      assertEquals(1, actions.size());
      assertEquals(BulkAction.Kind.DELETE, actions.get(0).getKind());
      assertEquals("my_index", actions.get(0).getIndex());
      assertEquals("key:metric", actions.get(0).getId());
    }
  }

  @Test
  @Timeout(10)
  void testEndToEndBatchingFlushIntervalCreateOpTypeAndClose() throws Exception {
    List<String> payloads = new CopyOnWriteArrayList<>();
    List<String> requestUris = new CopyOnWriteArrayList<>();
    HttpServer server =
        startBulkServer(
            exchange -> {
              requestUris.add(exchange.getRequestURI().toString());
              payloads.add(readBody(exchange));
              sendJson(exchange, 200, "{\"took\":1,\"errors\":false,\"items\":[]}");
            });

    try {
      ElasticsearchAccessor accessor =
          new ElasticsearchAccessor(
              gateway,
              URI.create("elasticsearch://127.0.0.1:" + server.getAddress().getPort() + "/ds_logs"),
              Map.of(
                  "elasticsearch.batch-size", 2,
                  "elasticsearch.flush-interval-ms", 100,
                  "elasticsearch.concurrent-batch-requests", 2,
                  "elasticsearch.op-type", "create",
                  "elasticsearch.pipeline", "my-pipeline"));

      BlockingQueue<Pair<Boolean, Throwable>> commits = new ArrayBlockingQueue<>(10);
      CommitCallback callback =
          (succ, err) -> ExceptionUtils.unchecked(() -> commits.put(Pair.of(succ, err)));

      try (ElasticsearchWriter writer = new ElasticsearchWriter(accessor)) {
        long now = System.currentTimeMillis();

        // Wildcard delete on empty buffer confirms immediately without sending to ES
        writer.write(event.deleteWildcard("gw1", now), now, callback);
        Pair<Boolean, Throwable> wcResult = commits.poll(5, TimeUnit.SECONDS);
        assertNotNull(wcResult);
        assertTrue(wcResult.getFirst());
        assertEquals(0, payloads.size());

        // Write 2 elements -> hits batch-size=2 and flushes immediately
        writer.write(metric.upsert("k1", now, 1.0f), now, callback);
        writer.write(metric.upsert("k2", now, 2.0f), now, callback);
        Pair<Boolean, Throwable> batch1 = commits.poll(5, TimeUnit.SECONDS);
        assertNotNull(batch1);
        assertTrue(batch1.getFirst());
        assertEquals(1, payloads.size());
        assertTrue(
            payloads.get(0).contains("\"create\":{\"_index\":\"ds_logs\",\"_id\":\"k1:metric\"}"));
        assertTrue(
            payloads.get(0).contains("\"create\":{\"_index\":\"ds_logs\",\"_id\":\"k2:metric\"}"));
        assertEquals("/_bulk?pipeline=my-pipeline", requestUris.get(0));

        // Write 1 element + wildcard delete -> flushed by flush-interval-ms timer
        writer.write(metric.upsert("k3", now, 3.0f), now, callback);
        writer.write(event.deleteWildcard("gw2", now), now, callback);
        Pair<Boolean, Throwable> batch2 = commits.poll(5, TimeUnit.SECONDS);
        assertNotNull(batch2);
        assertTrue(batch2.getFirst());
        assertEquals(2, payloads.size());

        // Write 1 more element -> flushed synchronously on close()
        writer.write(metric.upsert("k4", now, 4.0f), now, callback);
      }
      Pair<Boolean, Throwable> closeCommit = commits.poll(5, TimeUnit.SECONDS);
      assertNotNull(closeCommit);
      assertTrue(closeCommit.getFirst());
      assertEquals(3, payloads.size());
      assertTrue(payloads.get(2).contains("\"k4:metric\""));
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Timeout(10)
  void testSynchronousModeErrorPropagationAndRollbackDiscardsBuffer() throws Exception {
    AtomicInteger failNext = new AtomicInteger(1);
    List<String> payloads = new CopyOnWriteArrayList<>();
    HttpServer server =
        startBulkServer(
            exchange -> {
              payloads.add(readBody(exchange));
              if (failNext.getAndDecrement() > 0) {
                sendJson(exchange, 400, "{\"error\":\"bad request\"}");
              } else {
                sendJson(exchange, 200, "{\"took\":1,\"errors\":false,\"items\":[]}");
              }
            });

    try {
      ElasticsearchAccessor accessor =
          new ElasticsearchAccessor(
              gateway,
              URI.create("elasticsearch://127.0.0.1:" + server.getAddress().getPort() + "/idx"),
              Map.of(
                  "elasticsearch.batch-size", 2,
                  "elasticsearch.concurrent-batch-requests", 0,
                  "elasticsearch.max-retries", 0));

      ElasticsearchWriter writer = new ElasticsearchWriter(accessor);
      long now = System.currentTimeMillis();

      // Buffer 1 element, then rollback -> must NOT be flushed to ES
      AtomicReference<Boolean> discardedCommit = new AtomicReference<>();
      writer.write(metric.upsert("discarded", now, 1.0f), now, (s, e) -> discardedCommit.set(s));
      writer.rollback();
      assertNull(discardedCommit.get());
      assertEquals(0, payloads.size());

      // Trigger sync flush that fails with HTTP 400 -> CommitCallback receives failure
      AtomicReference<Pair<Boolean, Throwable>> failedCommit = new AtomicReference<>();
      writer.write(metric.upsert("k1", now, 1.0f), now, (s, e) -> {});
      writer.write(metric.upsert("k2", now, 2.0f), now, (s, e) -> failedCommit.set(Pair.of(s, e)));
      assertNotNull(failedCommit.get());
      assertFalse(failedCommit.get().getFirst());
      assertNotNull(failedCommit.get().getSecond());

      // Subsequent batch succeeds
      AtomicReference<Boolean> okCommit = new AtomicReference<>();
      writer.write(metric.upsert("k3", now, 3.0f), now, (s, e) -> okCommit.set(s));
      writer.close();
      // Idempotent second close
      writer.close();
      assertEquals(Boolean.TRUE, okCommit.get());
      assertEquals(2, payloads.size());
      assertFalse(payloads.get(0).contains("discarded"));
      assertTrue(payloads.get(1).contains("k3:metric"));

      // Writing after close throws IllegalStateException
      assertThrows(
          IllegalStateException.class,
          () -> writer.write(metric.upsert("k4", now, 4.0f), now, (s, e) -> {}));
      assertThrows(
          IllegalStateException.class,
          () -> writer.write(event.deleteWildcard("k4", now), now, (s, e) -> {}));
    } finally {
      server.stop(0);
    }
  }

  @Test
  @Timeout(10)
  void testBulkSizeMbTriggersFlush() throws Exception {
    CountDownLatch received = new CountDownLatch(1);
    HttpServer server =
        startBulkServer(
            exchange -> {
              readBody(exchange);
              sendJson(exchange, 200, "{\"took\":1,\"errors\":false,\"items\":[]}");
              received.countDown();
            });
    try {
      ElasticsearchAccessor accessor =
          new ElasticsearchAccessor(
              gateway,
              URI.create("elasticsearch://127.0.0.1:" + server.getAddress().getPort() + "/idx"),
              Map.of(
                  "elasticsearch.batch-size", 100_000,
                  "elasticsearch.bulk-size-mb", 1,
                  "elasticsearch.concurrent-batch-requests", 1));
      String bigPayload = "x".repeat(600 * 1024);
      try (ElasticsearchWriter writer = new ElasticsearchWriter(accessor)) {
        long now = System.currentTimeMillis();
        writer.write(event.upsert("k1", "1", now, bigPayload), now, (s, e) -> {});
        writer.write(event.upsert("k1", "2", now, bigPayload), now, (s, e) -> {});
        assertTrue(received.await(5, TimeUnit.SECONDS));
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  void testOrderedCommitTracker() {
    OrderedCommitTracker tracker = new OrderedCommitTracker();
    List<Pair<Boolean, Integer>> committed = new ArrayList<>();

    // Single in-order success
    tracker.register(1, record(committed, 1));
    tracker.complete(1, true, null);
    assertEquals(List.of(Pair.of(true, 1)), committed);

    // Out-of-order completion: 3 fails, 2 succeeds -> 2 must commit true, then 3 commits false!
    tracker.register(2, record(committed, 2));
    tracker.register(3, record(committed, 3));
    tracker.complete(3, false, new RuntimeException("boom"));
    assertEquals(1, committed.size());
    tracker.complete(2, true, null);
    assertEquals(List.of(Pair.of(true, 1), Pair.of(true, 2), Pair.of(false, 3)), committed);

    // Unknown execution ID is ignored
    tracker.complete(99, true, null);
    assertEquals(3, committed.size());

    // Abort suppresses subsequent completions
    tracker.register(4, record(committed, 4));
    tracker.abort();
    tracker.complete(4, true, null);
    assertEquals(3, committed.size());
  }

  private static CommitCallback record(List<Pair<Boolean, Integer>> target, int id) {
    return (succ, err) -> target.add(Pair.of(succ, id));
  }

  private interface ExchangeHandler {
    void handle(HttpExchange exchange) throws IOException;
  }

  private static HttpServer startBulkServer(ExchangeHandler handler) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/_bulk", handler::handle);
    server.start();
    return server;
  }

  private static String readBody(HttpExchange exchange) throws IOException {
    return new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
  }

  private static void sendJson(HttpExchange exchange, int status, String json) throws IOException {
    byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().set("Content-Type", "application/json");
    exchange.sendResponseHeaders(status, bytes.length);
    try (OutputStream os = exchange.getResponseBody()) {
      os.write(bytes);
    }
  }
}
