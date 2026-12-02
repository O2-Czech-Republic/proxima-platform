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
package cz.o2.proxima.direct.core.transaction;

import static cz.o2.proxima.direct.core.transaction.TransactionResourceManagerTest.runObservations;
import static org.junit.Assert.*;

import cz.o2.proxima.core.repository.AttributeDescriptor;
import cz.o2.proxima.core.repository.EntityDescriptor;
import cz.o2.proxima.core.repository.Repository;
import cz.o2.proxima.core.storage.StreamElement;
import cz.o2.proxima.core.transaction.KeyAttribute;
import cz.o2.proxima.core.transaction.KeyAttributes;
import cz.o2.proxima.core.transaction.Request;
import cz.o2.proxima.core.transaction.Response;
import cz.o2.proxima.core.transaction.Response.Flags;
import cz.o2.proxima.core.transaction.State;
import cz.o2.proxima.core.transform.UserGatewayIndex;
import cz.o2.proxima.core.util.ExceptionUtils;
import cz.o2.proxima.core.util.Optionals;
import cz.o2.proxima.core.util.TransformationRunner;
import cz.o2.proxima.direct.core.DirectDataOperator;
import cz.o2.proxima.direct.core.OnlineAttributeWriter;
import cz.o2.proxima.direct.core.randomaccess.KeyValue;
import cz.o2.proxima.direct.core.transaction.TransactionalOnlineAttributeWriter.Transaction;
import cz.o2.proxima.direct.core.transaction.TransactionalOnlineAttributeWriter.TransactionAware;
import cz.o2.proxima.direct.core.transaction.TransactionalOnlineAttributeWriter.TransactionRejectedException;
import cz.o2.proxima.direct.core.transaction.TransactionalOnlineAttributeWriter.TransactionRejectedRuntimeException;
import cz.o2.proxima.direct.core.view.CachedView;
import cz.o2.proxima.typesafe.config.ConfigFactory;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class TransactionalOnlineAttributeWriterTest {

  public static class TransactionAwareUserGatewayIndex extends UserGatewayIndex
      implements TransactionAware<TransactionAwareUserGatewayIndex>, Cloneable {

    private static final AtomicReference<Runnable> BEFORE_APPLY = new AtomicReference<>();

    private transient Transaction transaction;

    @Override
    public Transaction currentTransaction() {
      return Objects.requireNonNull(transaction);
    }

    @Override
    public TransactionAwareUserGatewayIndex withTransaction(Transaction transaction) {
      TransactionAwareUserGatewayIndex res =
          ExceptionUtils.uncheckedFactory(() -> (TransactionAwareUserGatewayIndex) super.clone());
      res.transaction = Objects.requireNonNull(transaction);
      return res;
    }

    @Override
    public int apply(StreamElement input, Collector<StreamElement> collector) {
      Objects.requireNonNull(currentTransaction());
      Runnable action = BEFORE_APPLY.get();
      if (action != null) {
        action.run();
      }
      return super.apply(input, collector);
    }
  }

  private final Repository repo =
      Repository.ofTest(
          ConfigFactory.parseString(
                  String.format(
                      "transformations.user-gateway.using = \"%s\"",
                      TransactionAwareUserGatewayIndex.class.getName()))
              .withFallback(ConfigFactory.load("test-transactions.conf"))
              .resolve());
  private final DirectDataOperator direct = repo.getOrCreateOperator(DirectDataOperator.class);
  private final EntityDescriptor gateway = repo.getEntity("gateway");
  private final EntityDescriptor user = repo.getEntity("user");
  private final AttributeDescriptor<byte[]> status = gateway.getAttribute("status");
  private final AttributeDescriptor<byte[]> device = gateway.getAttribute("device.*");
  private final AttributeDescriptor<byte[]> userGateways = user.getAttribute("gateway.*");
  private final AttributeDescriptor<byte[]> gatewayUsers = gateway.getAttribute("user.*");
  private final Deque<Response> toReturn = new ArrayDeque<>(100);
  private final List<Request> receivedRequests = Collections.synchronizedList(new ArrayList<>());

  private ServerTransactionManager manager;

  @Before
  public void setUp() {
    toReturn.clear();
    receivedRequests.clear();
    TransactionAwareUserGatewayIndex.BEFORE_APPLY.set(null);
    manager = direct.getServerTransactionManager();
    runObservations(
        manager,
        "test",
        (ingest, context) -> {
          String transactionId = ingest.getKey();
          if (ingest.getAttributeDescriptor().equals(manager.getRequestDesc())) {
            String responseId = manager.getRequestDesc().extractSuffix(ingest.getAttribute());
            Request request = Optionals.get(manager.getRequestDesc().valueOf(ingest));
            receivedRequests.add(request);
            Response response = Optional.ofNullable(toReturn.poll()).orElse(Response.empty());
            State state = manager.getCurrentState(transactionId);
            if (response.getFlags() == Response.Flags.OPEN) {
              state =
                  State.open(
                      response.getSeqId(), response.getStamp(), request.getInputAttributes());
            } else if (response.getFlags() == Response.Flags.COMMITTED) {
              state = state.committed(request.getOutputs());
            }
            manager.writeResponseAndUpdateState(
                transactionId, state, responseId, response, context::commit);
          } else {
            context.confirm();
          }
          return true;
        });
    TransformationRunner.runTransformations(repo, direct);
  }

  @After
  public void tearDown() {
    TransactionAwareUserGatewayIndex.BEFORE_APPLY.set(null);
    manager.close();
    direct.close();
  }

  @Test(timeout = 10_000)
  public void testSimpleWriteToTransaction() throws InterruptedException {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    OnlineAttributeWriter writer = Optionals.get(direct.getWriter(status));
    assertTrue(writer.isTransactional());
    // we successfully open and commit the transaction
    long stamp = 1234567890000L;
    toReturn.add(Response.forRequest(anyRequest()).open(1L, stamp));
    toReturn.add(Response.forRequest(anyRequest()).committed());
    CountDownLatch latch = new CountDownLatch(1);
    writer.write(
        StreamElement.upsert(
            gateway,
            status,
            UUID.randomUUID().toString(),
            "key",
            status.getName(),
            System.currentTimeMillis(),
            new byte[] {1, 2, 3}),
        (succ, exc) -> {
          if (exc != null) {
            exc.printStackTrace(System.err);
          }
          assertNull("Exception should be null, got " + exc, exc);
          assertTrue(succ);
          latch.countDown();
        });
    latch.await();
    Optional<KeyValue<byte[]>> res = view.get("key", status);
    assertTrue(res.isPresent());
    assertEquals("key", res.get().getKey());
    assertTrue(res.get().hasSequentialId());
    assertEquals(1L, res.get().getSequentialId());
    assertEquals(stamp, res.get().getStamp());
  }

  @Test(timeout = 10_000)
  public void testTransactionCreateUpdateCommit() throws InterruptedException {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    OnlineAttributeWriter writer = Optionals.get(direct.getWriter(status));
    assertTrue(writer.isTransactional());
    long stamp = 123456789000L;
    // we successfully open and commit the transaction
    toReturn.add(Response.forRequest(anyRequest()).open(1L, stamp));
    toReturn.add(Response.forRequest(anyRequest()).updated());
    toReturn.add(Response.forRequest(anyRequest()).committed());
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);
    CountDownLatch latch = new CountDownLatch(1);
    try (TransactionalOnlineAttributeWriter.Transaction t = writer.transactional().begin()) {
      t.update(Collections.singletonList(ka));
      t.update(Collections.singletonList(ka));
      t.commitWrite(
          Collections.singletonList(
              StreamElement.upsert(
                  gateway,
                  status,
                  UUID.randomUUID().toString(),
                  "key",
                  status.getName(),
                  System.currentTimeMillis(),
                  new byte[] {1, 2, 3})),
          (succ, exc) -> {
            assertTrue(succ);
            assertNull(exc);
            latch.countDown();
          });
    }
    latch.await();
    Optional<KeyValue<byte[]>> res = view.get("key", status);
    assertTrue(res.isPresent());
    assertEquals("key", res.get().getKey());
    assertTrue(res.get().hasSequentialId());
    assertEquals(1L, res.get().getSequentialId());
    assertEquals(stamp, res.get().getStamp());
  }

  @Test(timeout = 10_000)
  public void testTransactionCreateCommit() throws InterruptedException {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    OnlineAttributeWriter writer = Optionals.get(direct.getWriter(status));
    assertTrue(writer.isTransactional());
    long stamp = 123456789000L;
    // we successfully open and commit the transaction
    toReturn.add(Response.forRequest(anyRequest()).open(1L, stamp));
    toReturn.add(Response.forRequest(anyRequest()).committed());
    CountDownLatch latch = new CountDownLatch(1);
    try (TransactionalOnlineAttributeWriter.Transaction t = writer.transactional().begin()) {
      t.commitWrite(
          Collections.singletonList(
              StreamElement.upsert(
                  gateway,
                  status,
                  UUID.randomUUID().toString(),
                  "key",
                  status.getName(),
                  System.currentTimeMillis(),
                  new byte[] {1, 2, 3})),
          (succ, exc) -> {
            assertTrue(succ);
            assertNull(exc);
            latch.countDown();
          });
    }
    latch.await();
    Optional<KeyValue<byte[]>> res = view.get("key", status);
    assertTrue(res.isPresent());
    assertEquals("key", res.get().getKey());
    assertTrue(res.get().hasSequentialId());
    assertEquals(1L, res.get().getSequentialId());
    assertEquals(stamp, res.get().getStamp());
  }

  @Test(timeout = 10_000)
  public void testTransactionCreateUpdateCommitMultipleOutputs() throws InterruptedException {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    OnlineAttributeWriter writer = Optionals.get(direct.getWriter(status));
    assertTrue(writer.isTransactional());
    long stamp = 123456789000L;
    // we successfully open and commit the transaction
    toReturn.add(Response.forRequest(anyRequest()).open(1L, stamp));
    toReturn.add(Response.forRequest(anyRequest()).updated());
    toReturn.add(Response.forRequest(anyRequest()).committed());
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);
    CountDownLatch latch = new CountDownLatch(1);
    try (TransactionalOnlineAttributeWriter.Transaction t = writer.transactional().begin()) {
      t.update(Collections.singletonList(ka));
      t.update(Collections.singletonList(ka));
      t.commitWrite(
          Arrays.asList(
              StreamElement.upsert(
                  gateway,
                  status,
                  UUID.randomUUID().toString(),
                  "key",
                  status.getName(),
                  System.currentTimeMillis(),
                  new byte[] {1, 2, 3}),
              StreamElement.upsert(
                  gateway,
                  status,
                  UUID.randomUUID().toString(),
                  "key2",
                  status.getName(),
                  System.currentTimeMillis() + 1,
                  new byte[] {1, 2, 3})),
          (succ, exc) -> {
            assertTrue(succ);
            assertNull(exc);
            latch.countDown();
          });
    }
    latch.await();
    while (!view.get("key", status).isPresent()) {
      // need to wait for the transformation
      TimeUnit.MILLISECONDS.sleep(100);
    }
    Optional<KeyValue<byte[]>> res = view.get("key", status);
    assertTrue(res.isPresent());
    assertEquals("key", res.get().getKey());
    assertTrue(res.get().hasSequentialId());
    assertEquals(1L, res.get().getSequentialId());
    assertEquals(stamp, res.get().getStamp());

    while (!view.get("key2", status).isPresent()) {
      // need to wait for the transformation
      TimeUnit.MILLISECONDS.sleep(100);
    }
    res = view.get("key2", status);
    assertTrue(res.isPresent());
    assertEquals("key2", res.get().getKey());
    assertTrue(res.get().hasSequentialId());
    assertEquals(1L, res.get().getSequentialId());
    assertEquals(stamp, res.get().getStamp());
  }

  @Test(timeout = 10_000)
  public void testTransactionCreateUpdateCommitRejected() throws InterruptedException {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    OnlineAttributeWriter writer = Optionals.get(direct.getWriter(status));
    assertTrue(writer.isTransactional());
    long stamp = 123456789000L;
    // we successfully open and commit the transaction
    toReturn.add(Response.forRequest(anyRequest()).open(1L, stamp));
    toReturn.add(Response.forRequest(anyRequest()).updated());
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);
    BlockingQueue<TransactionRejectedException> ex = new ArrayBlockingQueue<>(1);
    try (TransactionalOnlineAttributeWriter.Transaction t = writer.transactional().begin()) {
      t.update(Collections.singletonList(ka));
      t.update(Collections.singletonList(ka));
      t.commitWrite(
          Collections.singletonList(
              StreamElement.upsert(
                  gateway,
                  status,
                  UUID.randomUUID().toString(),
                  "key",
                  status.getName(),
                  System.currentTimeMillis(),
                  new byte[] {1, 2, 3})),
          (succ, exc) -> {
            assertFalse(succ);
            ex.add((TransactionRejectedException) exc);
          });
    }
    assertNotNull(ex.take());
  }

  @Test(timeout = 10_000)
  public void testTransactionCommitReject() throws InterruptedException {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    OnlineAttributeWriter writer = Optionals.get(direct.getWriter(status));
    assertTrue(writer.isTransactional());
    // we successfully open and commit the transaction
    toReturn.add(Response.forRequest(anyRequest()).open(1L, 123456789000L));
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    CountDownLatch latch = new CountDownLatch(1);
    writer.write(
        StreamElement.upsert(
            gateway,
            status,
            UUID.randomUUID().toString(),
            "key",
            status.getName(),
            System.currentTimeMillis(),
            new byte[] {1, 2, 3}),
        (succ, exc) -> {
          assertFalse(succ);
          assertNotNull(exc);
          assertTrue(exc instanceof TransactionRejectedException);
          latch.countDown();
        });
    latch.await();
  }

  @Test(timeout = 10000)
  public void testGlobalTransactionWriter() throws InterruptedException {
    TransactionalOnlineAttributeWriter writer = direct.getGlobalTransactionWriter();
    assertTrue(user.isTransactional());
    // we successfully open and commit the transaction
    long stamp = 1234567890000L;
    toReturn.add(Response.forRequest(anyRequest()).open(1L, stamp));
    toReturn.add(Response.forRequest(anyRequest()).committed());
    try (Transaction t = writer.begin()) {
      CachedView view = Optionals.get(direct.getCachedView(userGateways));
      view.assign(view.getPartitions());
      CountDownLatch latch = new CountDownLatch(1);
      t.commitWrite(
          Collections.singletonList(
              StreamElement.upsert(
                  user,
                  userGateways,
                  UUID.randomUUID().toString(),
                  "key",
                  userGateways.toAttributePrefix() + "gw1",
                  System.currentTimeMillis(),
                  new byte[] {1, 2, 3})),
          (succ, exc) -> {
            assertTrue(succ);
            assertNull(exc);
            latch.countDown();
          });
      latch.await();
      Optional<KeyValue<byte[]>> res;
      while (true) {
        res = view.get("key", userGateways.toAttributePrefix() + "gw1", userGateways);
        if (res.isPresent()) {
          break;
        }
        TimeUnit.MILLISECONDS.sleep(100);
      }
      assertEquals("key", res.get().getKey());
      assertTrue(res.get().hasSequentialId());
      assertEquals(1L, res.get().getSequentialId());
      assertEquals(stamp, res.get().getStamp());
    }
  }

  @Test(timeout = 10000)
  public void testTransactionReopen() throws InterruptedException {
    TransactionalOnlineAttributeWriter writer = direct.getGlobalTransactionWriter();
    assertTrue(user.isTransactional());
    toReturn.add(Response.forRequest(anyRequest()).duplicate(1L));
    String transactionId = UUID.randomUUID().toString();
    BlockingQueue<TransactionRejectedException> res = new ArrayBlockingQueue<>(1);
    try (Transaction t = writer.begin(transactionId)) {
      t.beginGlobal();
      t.commitWrite(
          Collections.emptyList(), (succ, exc) -> res.add((TransactionRejectedException) exc));
    }
    assertEquals(Flags.DUPLICATE, res.take().getResponseFlags());
  }

  @Test(timeout = 10000)
  public void testTransactionReopenWithUpdate() throws InterruptedException {
    TransactionalOnlineAttributeWriter writer = direct.getGlobalTransactionWriter();
    assertTrue(user.isTransactional());
    for (int i = 0; i < 2; i++) {
      toReturn.add(Response.forRequest(anyRequest()).duplicate(1L));
    }
    String transactionId = UUID.randomUUID().toString();
    BlockingQueue<TransactionRejectedException> res = new ArrayBlockingQueue<>(1);
    try (Transaction t = writer.begin(transactionId)) {
      t.beginGlobal();
      t.update(List.of(KeyAttributes.ofMissingAttribute(gateway, "key", device, "dummy")));
      t.commitWrite(
          Collections.emptyList(), (succ, exc) -> res.add((TransactionRejectedException) exc));
    }
    assertEquals(Flags.DUPLICATE, res.take().getResponseFlags());
  }

  @Test(timeout = 10_000)
  public void testWriteInTransactionWithTransform() throws InterruptedException {
    List<AttributeDescriptor<byte[]>> attrs = Arrays.asList(userGateways, gatewayUsers);
    for (int i = 0; i < 2; i++) {
      CachedView view = Optionals.get(direct.getCachedView(attrs.get(i)));
      CachedView view2 = Optionals.get(direct.getCachedView(attrs.get((i + 1) % 2)));
      view.assign(view.getPartitions());
      view2.assign(view2.getPartitions());
      OnlineAttributeWriter writer = Optionals.get(direct.getWriter(attrs.get(i)));
      assertTrue(writer.isTransactional());
      // we successfully open and commit the transaction
      long stamp = 1234567890000L;
      toReturn.add(Response.forRequest(anyRequest()).open(1L, stamp));
      toReturn.add(Response.forRequest(anyRequest()).committed());
      CountDownLatch latch = new CountDownLatch(1);
      writer.write(
          StreamElement.upsert(
              i == 0 ? user : gateway,
              attrs.get(i),
              UUID.randomUUID().toString(),
              "key",
              attrs.get(i).toAttributePrefix() + "other",
              System.currentTimeMillis(),
              new byte[] {1, 2, 3}),
          (succ, exc) -> {
            assertTrue("Failed to write " + exc, succ);
            assertNull(exc);
            latch.countDown();
          });
      latch.await();
      List<KeyValue<byte[]>> res = new ArrayList<>();
      view.scanWildcard("key", attrs.get(i), res::add);
      assertEquals(1, res.size());
      assertEquals("key", res.get(0).getKey());
      assertTrue(res.get(0).hasSequentialId());
      assertEquals(1L, res.get(0).getSequentialId());
      assertEquals(stamp, res.get(0).getStamp());
      assertEquals(attrs.get(i).toAttributePrefix() + "other", res.get(0).getAttribute());

      res.clear();
      view2.scanWildcard("other", attrs.get((i + 1) % 2), res::add);
      assertEquals(1, res.size());
      assertEquals("other", res.get(0).getKey());
      assertTrue(res.get(0).hasSequentialId());
      assertEquals(1L, res.get(0).getSequentialId());
      assertEquals(stamp, res.get(0).getStamp());
      assertEquals(attrs.get((i + 1) % 2).toAttributePrefix() + "key", res.get(0).getAttribute());
    }
  }

  @Test(timeout = 10_000)
  public void testTransactionTryCommitUpToDateThenCommit() throws Exception {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    long stamp = 123456789000L;
    toReturn.add(Response.forRequest(anyRequest()).open(1L, stamp));
    toReturn.add(Response.forRequest(anyRequest()).updated());
    toReturn.add(Response.forRequest(anyRequest()).committed());
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);
    CountDownLatch latch = new CountDownLatch(1);
    try (Transaction t = writer.begin()) {
      // no-op when UNKNOWN
      t.tryCommit();
      t.update(Collections.singletonList(ka));
      // verifies up-to-date without committing
      t.tryCommit();
      assertEquals(State.Flags.OPEN, t.getState());
      t.commitWrite(
          Collections.singletonList(
              StreamElement.upsert(
                  gateway,
                  status,
                  UUID.randomUUID().toString(),
                  "key",
                  status.getName(),
                  System.currentTimeMillis(),
                  new byte[] {1, 2, 3})),
          (succ, exc) -> {
            assertTrue(succ);
            assertNull(exc);
            latch.countDown();
          });
    }
    latch.await();
    assertEquals(
        Arrays.asList(Request.Flags.OPEN, Request.Flags.TRY_COMMIT, Request.Flags.COMMIT),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));
    assertTrue(view.get("key", status).isPresent());
  }

  @Test(timeout = 10_000)
  public void testTransactionTryCommitRejected() {
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    toReturn.add(Response.forRequest(anyRequest()).open(1L, 123456789000L));
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);
    try (Transaction t = writer.begin()) {
      t.update(Collections.singletonList(ka));
      TransactionRejectedException ex =
          assertThrows(TransactionRejectedException.class, t::tryCommit);
      assertEquals(Flags.ABORTED, ex.getResponseFlags());
      assertEquals(State.Flags.ABORTED, t.getState());
    }
    // no ROLLBACK sent because transaction was already ABORTED by TRY_COMMIT
    assertEquals(
        Arrays.asList(Request.Flags.OPEN, Request.Flags.TRY_COMMIT),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));
  }

  @Test(timeout = 10_000)
  public void testRunCommitSuccess() throws Exception {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    long stamp = 123456789000L;
    toReturn.add(Response.forRequest(anyRequest()).open(1L, stamp));
    toReturn.add(Response.forRequest(anyRequest()).committed());
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);

    String res =
        writer.call(
            t -> {
              t.update(Collections.singletonList(ka));
              t.write(
                  StreamElement.upsert(
                      gateway,
                      status,
                      UUID.randomUUID().toString(),
                      "key",
                      status.getName(),
                      System.currentTimeMillis(),
                      new byte[] {1, 2, 3}));
              return "ok";
            });
    assertEquals("ok", res);
    assertTrue(view.get("key", status).isPresent());
  }

  @Test(timeout = 10_000)
  public void testRunRuntimeExceptionWhenUpToDateRethrowsOriginal() {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    toReturn.add(Response.forRequest(anyRequest()).open(1L, 123456789000L));
    toReturn.add(Response.forRequest(anyRequest()).updated());
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);

    IllegalStateException expected = new IllegalStateException("precondition failed");
    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                writer.run(
                    t -> {
                      t.update(Collections.singletonList(ka));
                      t.write(
                          StreamElement.upsert(
                              gateway,
                              status,
                              UUID.randomUUID().toString(),
                              "key",
                              status.getName(),
                              System.currentTimeMillis(),
                              new byte[] {1, 2, 3}));
                      throw expected;
                    }));
    assertSame(expected, thrown);
    // outputs must not be committed
    assertFalse(view.get("key", status).isPresent());
    assertEquals(
        Arrays.asList(Request.Flags.OPEN, Request.Flags.TRY_COMMIT, Request.Flags.ROLLBACK),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));
  }

  @Test(timeout = 10_000)
  public void testRunRuntimeExceptionWhenStaleThrowsRejected() {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    toReturn.add(Response.forRequest(anyRequest()).open(1L, 123456789000L));
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);

    TransactionRejectedException thrown =
        assertThrows(
            TransactionRejectedException.class,
            () ->
                writer.run(
                    t -> {
                      t.update(Collections.singletonList(ka));
                      t.write(
                          StreamElement.upsert(
                              gateway,
                              status,
                              UUID.randomUUID().toString(),
                              "key",
                              status.getName(),
                              System.currentTimeMillis(),
                              new byte[] {1, 2, 3}));
                      throw new IllegalStateException("stale precondition failure");
                    }));
    assertEquals(Flags.ABORTED, thrown.getResponseFlags());
    assertFalse(view.get("key", status).isPresent());
    assertEquals(
        Arrays.asList(Request.Flags.OPEN, Request.Flags.TRY_COMMIT),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));
  }

  @Test(timeout = 10_000)
  public void testRunRuntimeExceptionWhenAlreadyAbortedThrowsRejected() {
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);

    TransactionRejectedException thrown =
        assertThrows(
            TransactionRejectedException.class,
            () ->
                writer.run(
                    t -> {
                      t.update(Collections.singletonList(ka));
                      // wait for OPEN response (ABORTED) to arrive before throwing
                      t.sync();
                      assertEquals(State.Flags.ABORTED, t.getState());
                      throw new IllegalStateException("precondition failed on aborted tx");
                    }));
    assertEquals(Flags.ABORTED, thrown.getResponseFlags());
    assertEquals(
        Collections.singletonList(Request.Flags.OPEN),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));
  }

  @Test(timeout = 10_000)
  public void testRunRuntimeExceptionWhenUnknownSkipsTryCommit() {
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    IllegalArgumentException expected = new IllegalArgumentException("invalid arg");
    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                writer.run(
                    t -> {
                      throw expected;
                    }));
    assertSame(expected, thrown);
    assertTrue(receivedRequests.isEmpty());
  }

  @Test(timeout = 10_000)
  public void testRunUnwrapsTransactionRejectedRuntimeException() {
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    TransactionRejectedException inner = new TransactionRejectedException("tx", Flags.ABORTED);
    TransactionRejectedException thrown =
        assertThrows(
            TransactionRejectedException.class,
            () ->
                writer.run(
                    t -> {
                      throw new TransactionRejectedRuntimeException(inner);
                    }));
    assertSame(inner, thrown);
    assertTrue(receivedRequests.isEmpty());
  }

  @Test(timeout = 10_000)
  public void testTransformThrowsTransactionRejectedRuntimeExceptionUnwrapped()
      throws InterruptedException {
    OnlineAttributeWriter writer = Optionals.get(direct.getWriter(userGateways));
    TransactionRejectedException inner = new TransactionRejectedException("tx", Flags.ABORTED);
    TransactionAwareUserGatewayIndex.BEFORE_APPLY.set(
        () -> {
          throw new TransactionRejectedRuntimeException(inner);
        });
    toReturn.add(Response.forRequest(anyRequest()).open(1L, 1234567890000L));
    BlockingQueue<Throwable> err = new ArrayBlockingQueue<>(1);
    writer.write(
        StreamElement.upsert(
            user,
            userGateways,
            UUID.randomUUID().toString(),
            "key",
            userGateways.toAttributePrefix() + "other",
            System.currentTimeMillis(),
            new byte[] {1, 2, 3}),
        (succ, exc) -> {
          assertFalse(succ);
          err.add(exc);
        });
    assertSame(inner, err.take());
    assertEquals(
        Collections.singletonList(Request.Flags.OPEN),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));
  }

  @Test(timeout = 10_000)
  public void testTransformThrowsRuntimeExceptionUpToDateVsStale() throws InterruptedException {
    OnlineAttributeWriter writer = Optionals.get(direct.getWriter(userGateways));
    IllegalStateException expected = new IllegalStateException("transform precondition failed");
    TransactionAwareUserGatewayIndex.BEFORE_APPLY.set(
        () -> {
          throw expected;
        });

    // Up-to-date: OPEN -> TRY_COMMIT (UPDATED) -> ROLLBACK (ABORTED) -> original RuntimeException
    toReturn.add(Response.forRequest(anyRequest()).open(1L, 1234567890000L));
    toReturn.add(Response.forRequest(anyRequest()).updated());
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    BlockingQueue<Throwable> err = new ArrayBlockingQueue<>(1);
    writer.write(
        StreamElement.upsert(
            user,
            userGateways,
            UUID.randomUUID().toString(),
            "key",
            userGateways.toAttributePrefix() + "other",
            System.currentTimeMillis(),
            new byte[] {1, 2, 3}),
        (succ, exc) -> {
          assertFalse(succ);
          err.add(exc);
        });
    assertSame(expected, err.take());
    assertEquals(
        Arrays.asList(Request.Flags.OPEN, Request.Flags.TRY_COMMIT, Request.Flags.ROLLBACK),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));

    // Stale: OPEN -> TRY_COMMIT (ABORTED) -> TransactionRejectedException
    receivedRequests.clear();
    toReturn.add(Response.forRequest(anyRequest()).open(2L, 1234567890000L));
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    writer.write(
        StreamElement.upsert(
            user,
            userGateways,
            UUID.randomUUID().toString(),
            "key",
            userGateways.toAttributePrefix() + "other",
            System.currentTimeMillis(),
            new byte[] {1, 2, 3}),
        (succ, exc) -> {
          assertFalse(succ);
          err.add(exc);
        });
    Throwable staleErr = err.take();
    assertTrue(
        "Expected TransactionRejectedException, got " + staleErr,
        staleErr instanceof TransactionRejectedException);
    assertEquals(
        Arrays.asList(Request.Flags.OPEN, Request.Flags.TRY_COMMIT),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));
  }

  @Test(timeout = 10_000)
  public void testRunConsumerAndBufferedTransactionAccessors() throws Exception {
    CachedView view = Optionals.get(direct.getCachedView(status));
    view.assign(view.getPartitions());
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    long stamp = 123456789000L;
    toReturn.add(Response.forRequest(anyRequest()).open(1L, stamp));
    toReturn.add(Response.forRequest(anyRequest()).updated());
    toReturn.add(Response.forRequest(anyRequest()).committed());
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);

    // No-op when nothing read and nothing written
    writer.run(t -> {});
    assertTrue(receivedRequests.isEmpty());

    // Normal run(Consumer) exercising BufferedTransaction accessors, tryCommit, addOutputs
    writer.run(
        t -> {
          assertNotNull(t.getTransactionId());
          t.update(Collections.singletonList(ka));
          t.sync();
          assertEquals(1L, t.getSequentialId());
          assertEquals(stamp, t.getStamp());
          t.tryCommit();
          t.addOutputs(
              Collections.singletonList(
                  StreamElement.upsert(
                      gateway,
                      status,
                      UUID.randomUUID().toString(),
                      "key",
                      status.getName(),
                      System.currentTimeMillis(),
                      new byte[] {1, 2, 3})));
        });
    assertTrue(view.get("key", status).isPresent());
    assertEquals(
        Arrays.asList(Request.Flags.OPEN, Request.Flags.TRY_COMMIT, Request.Flags.COMMIT),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));
  }

  @Test(timeout = 10_000)
  public void testRunCommitRejectedAndDirectRejectedException() {
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);

    // Commit rejected
    toReturn.add(Response.forRequest(anyRequest()).open(1L, 123456789000L));
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    TransactionRejectedException commitRej =
        assertThrows(
            TransactionRejectedException.class,
            () ->
                writer.run(
                    t -> {
                      t.update(Collections.singletonList(ka));
                      t.write(
                          StreamElement.upsert(
                              gateway,
                              status,
                              UUID.randomUUID().toString(),
                              "key",
                              status.getName(),
                              System.currentTimeMillis(),
                              new byte[] {1, 2, 3}));
                    }));
    assertEquals(Flags.ABORTED, commitRej.getResponseFlags());

    // Body directly throws TransactionRejectedException (via tryCommit)
    receivedRequests.clear();
    toReturn.add(Response.forRequest(anyRequest()).open(2L, 123456789000L));
    toReturn.add(Response.forRequest(anyRequest()).duplicate(2L));
    TransactionRejectedException directRej =
        assertThrows(
            TransactionRejectedException.class,
            () ->
                writer.run(
                    t -> {
                      t.update(Collections.singletonList(ka));
                      t.tryCommit();
                    }));
    assertEquals(Flags.DUPLICATE, directRej.getResponseFlags());
  }

  @Test(timeout = 10_000)
  public void testRunPropagatesTransformRuntimeExceptionAndError() {
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(userGateways)).transactional();
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(user, "key", userGateways, 1L, "other");

    // RuntimeException from transform during commitSync -> tryCommit verified -> rolled back ->
    // rethrown without double tryCommit in call()
    IllegalStateException expected = new IllegalStateException("transform failed");
    TransactionAwareUserGatewayIndex.BEFORE_APPLY.set(
        () -> {
          throw expected;
        });
    toReturn.add(Response.forRequest(anyRequest()).open(1L, 123456789000L));
    toReturn.add(Response.forRequest(anyRequest()).updated());
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                writer.run(
                    t -> {
                      t.update(Collections.singletonList(ka));
                      t.write(
                          StreamElement.upsert(
                              user,
                              userGateways,
                              UUID.randomUUID().toString(),
                              "key",
                              userGateways.toAttributePrefix() + "other",
                              System.currentTimeMillis(),
                              new byte[] {1, 2, 3}));
                    }));
    assertSame(expected, thrown);
    assertEquals(
        Arrays.asList(Request.Flags.OPEN, Request.Flags.TRY_COMMIT, Request.Flags.ROLLBACK),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));

    // Error from transform during commitSync -> rolled back (no TRY_COMMIT) and Error propagated
    receivedRequests.clear();
    AssertionError expectedError = new AssertionError("transform error");
    TransactionAwareUserGatewayIndex.BEFORE_APPLY.set(
        () -> {
          throw expectedError;
        });
    toReturn.add(Response.forRequest(anyRequest()).open(2L, 123456789000L));
    toReturn.add(Response.forRequest(anyRequest()).aborted());
    AssertionError thrownError =
        assertThrows(
            AssertionError.class,
            () ->
                writer.run(
                    t -> {
                      t.update(Collections.singletonList(ka));
                      t.write(
                          StreamElement.upsert(
                              user,
                              userGateways,
                              UUID.randomUUID().toString(),
                              "key",
                              userGateways.toAttributePrefix() + "other",
                              System.currentTimeMillis(),
                              new byte[] {1, 2, 3}));
                    }));
    assertSame(expectedError, thrownError);
    assertEquals(
        Arrays.asList(Request.Flags.OPEN, Request.Flags.ROLLBACK),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));
  }

  @Test(timeout = 10_000)
  public void testTryCommitDuplicateAfterOpenAndAfterCommitAttemptedAndInterrupted()
      throws Exception {
    TransactionalOnlineAttributeWriter writer =
        Optionals.get(direct.getWriter(status)).transactional();
    KeyAttribute ka = KeyAttributes.ofAttributeDescriptor(gateway, "key", status, 1L);

    // OPEN returns DUPLICATE -> state becomes COMMITTED -> tryCommit() rejects with DUPLICATE
    toReturn.add(Response.forRequest(anyRequest()).duplicate(5L));
    try (Transaction t = writer.begin()) {
      t.update(Collections.singletonList(ka));
      t.sync();
      assertEquals(State.Flags.COMMITTED, t.getState());
      TransactionRejectedException ex =
          assertThrows(TransactionRejectedException.class, t::tryCommit);
      assertEquals(Flags.DUPLICATE, ex.getResponseFlags());
    }

    // tryCommit() is a no-op once commitAttempted == true
    receivedRequests.clear();
    toReturn.add(Response.forRequest(anyRequest()).open(6L, 123456789000L));
    toReturn.add(Response.forRequest(anyRequest()).committed());
    CountDownLatch latch = new CountDownLatch(1);
    try (Transaction t = writer.begin()) {
      t.update(Collections.singletonList(ka));
      t.commitWrite(Collections.emptyList(), (succ, exc) -> latch.countDown());
      t.tryCommit();
    }
    latch.await();
    assertEquals(
        Arrays.asList(Request.Flags.OPEN, Request.Flags.COMMIT),
        receivedRequests.stream().map(Request::getFlags).collect(Collectors.toList()));

    // InterruptedException during tryCommit restores interrupt flag and throws rejected
    toReturn.add(Response.forRequest(anyRequest()).open(7L, 123456789000L));
    try (Transaction t = writer.begin()) {
      t.update(Collections.singletonList(ka));
      t.sync();
      Thread.currentThread().interrupt();
      try {
        TransactionRejectedException ex =
            assertThrows(TransactionRejectedException.class, t::tryCommit);
        assertEquals(Flags.ABORTED, ex.getResponseFlags());
        assertTrue(Thread.interrupted());
      } finally {
        Thread.interrupted();
      }
    }
  }

  private Request anyRequest() {
    return Request.builder().build();
  }
}
