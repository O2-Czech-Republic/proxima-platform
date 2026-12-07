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

import cz.o2.proxima.core.storage.StreamElement;
import cz.o2.proxima.direct.core.BulkAttributeWriter;
import cz.o2.proxima.direct.core.CommitCallback;
import cz.o2.proxima.direct.io.elasticsearch.ElasticsearchAccessor.OpType;
import cz.o2.proxima.direct.io.elasticsearch.ElasticsearchBulkClient.BulkAction;
import cz.o2.proxima.internal.com.google.common.annotations.VisibleForTesting;
import jakarta.annotation.Nullable;
import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.extern.slf4j.Slf4j;

/**
 * {@link BulkAttributeWriter} writing upserts and deletes to Elasticsearch via the HTTP {@code
 * _bulk} NDJSON API.
 */
@Slf4j
public class ElasticsearchWriter implements BulkAttributeWriter {

  private static final long BYTES_PER_MB = 1024L * 1024L;

  /**
   * Ensures {@link CommitCallback}s for concurrently executing bulk batches are invoked strictly in
   * submission order, preserving each batch's own success/failure status.
   */
  @VisibleForTesting
  static final class OrderedCommitTracker {

    private static final class CompletedCommit {
      final CommitCallback callback;
      final boolean success;
      final @Nullable Throwable error;

      CompletedCommit(CommitCallback callback, boolean success, @Nullable Throwable error) {
        this.callback = callback;
        this.success = success;
        this.error = error;
      }
    }

    private final NavigableMap<Long, CommitCallback> pending = new TreeMap<>();
    private final NavigableMap<Long, CompletedCommit> completed = new TreeMap<>();
    private boolean aborted = false;

    synchronized void register(long executionId, CommitCallback callback) {
      if (!aborted) {
        pending.put(executionId, callback);
      }
    }

    void complete(long executionId, boolean success, @Nullable Throwable error) {
      List<CompletedCommit> readyToCommit = new ArrayList<>();
      synchronized (this) {
        if (aborted) {
          return;
        }
        CommitCallback callback = pending.remove(executionId);
        if (callback == null) {
          log.warn("Missing commit callback for execution ID {}", executionId);
          return;
        }
        completed.put(executionId, new CompletedCommit(callback, success, error));
        long lowestPending = pending.isEmpty() ? Long.MAX_VALUE : pending.firstKey();
        List<Long> readyIds = new ArrayList<>(completed.headMap(lowestPending).keySet());
        for (Long id : readyIds) {
          readyToCommit.add(completed.remove(id));
        }
      }
      // Invoke callbacks outside the monitor to avoid deadlocks if a callback triggers rollback().
      for (CompletedCommit entry : readyToCommit) {
        entry.callback.commit(entry.success, entry.error);
      }
    }

    synchronized void abort() {
      aborted = true;
      pending.clear();
      completed.clear();
    }
  }

  /** Internal batching and execution abstraction for {@link ElasticsearchWriter}. */
  @VisibleForTesting
  interface BulkWriter extends Closeable {

    void add(BulkAction action, CommitCallback commit);

    void skip(CommitCallback commit);

    void abort();
  }

  private static final class PendingBatch {
    final long executionId;
    final List<BulkAction> actions;

    PendingBatch(long executionId, List<BulkAction> actions) {
      this.executionId = executionId;
      this.actions = actions;
    }
  }

  @VisibleForTesting
  static final class HttpBulkWriter implements BulkWriter {

    private final ElasticsearchBulkClient bulkClient;
    private final OrderedCommitTracker commitTracker = new OrderedCommitTracker();
    private final int maxActions;
    private final long maxBulkBytes;
    private final int concurrentRequests;
    private final @Nullable Semaphore concurrencyPermits;
    private final @Nullable ExecutorService workerExecutor;
    private final @Nullable ScheduledExecutorService flushScheduler;
    private final @Nullable ScheduledFuture<?> flushTask;

    private final Object lock = new Object();
    private List<BulkAction> buffer = new ArrayList<>();
    private long bufferBytes = 0L;
    private @Nullable CommitCallback lastBufferedCommit = null;
    private long nextExecutionId = 1L;
    private int inFlightCount = 0;
    private boolean closed = false;
    private boolean aborted = false;

    HttpBulkWriter(ElasticsearchAccessor accessor, ElasticsearchBulkClient bulkClient) {
      this.bulkClient = bulkClient;
      this.maxActions = accessor.getBatchSize();
      this.maxBulkBytes = accessor.getBulkSizeMb() * BYTES_PER_MB;
      this.concurrentRequests = accessor.getConcurrentRequests();
      String namePrefix = "es-writer-" + accessor.getIndexName();

      if (concurrentRequests > 0) {
        this.concurrencyPermits = new Semaphore(concurrentRequests);
        AtomicInteger workerNum = new AtomicInteger();
        this.workerExecutor =
            Executors.newFixedThreadPool(
                concurrentRequests,
                r -> {
                  Thread t = new Thread(r, namePrefix + "-worker-" + workerNum.incrementAndGet());
                  t.setDaemon(true);
                  return t;
                });
      } else {
        this.concurrencyPermits = null;
        this.workerExecutor = null;
      }

      int flushIntervalMs = accessor.getFlushIntervalMs();
      if (flushIntervalMs > 0) {
        this.flushScheduler =
            Executors.newSingleThreadScheduledExecutor(
                r -> {
                  Thread t = new Thread(r, namePrefix + "-flush");
                  t.setDaemon(true);
                  return t;
                });
        this.flushTask =
            flushScheduler.scheduleWithFixedDelay(
                this::flushIfNonEmpty, flushIntervalMs, flushIntervalMs, TimeUnit.MILLISECONDS);
      } else {
        this.flushScheduler = null;
        this.flushTask = null;
      }
    }

    @Override
    public void add(BulkAction action, CommitCallback commit) {
      final PendingBatch detached;
      synchronized (lock) {
        if (closed || aborted) {
          throw new IllegalStateException("ElasticsearchWriter is already closed");
        }
        buffer.add(action);
        bufferBytes += action.getByteSize();
        lastBufferedCommit = commit;
        if (buffer.size() >= maxActions || bufferBytes >= maxBulkBytes) {
          detached = detachBufferLocked();
        } else {
          detached = null;
        }
      }
      if (detached != null) {
        dispatch(detached);
      }
    }

    @Override
    public void skip(CommitCallback commit) {
      long immediateId = -1L;
      synchronized (lock) {
        if (closed || aborted) {
          throw new IllegalStateException("ElasticsearchWriter is already closed");
        }
        if (!buffer.isEmpty()) {
          lastBufferedCommit = commit;
        } else {
          immediateId = nextExecutionId++;
          commitTracker.register(immediateId, commit);
        }
      }
      if (immediateId >= 0) {
        commitTracker.complete(immediateId, true, null);
      }
    }

    private void flushIfNonEmpty() {
      final PendingBatch detached;
      synchronized (lock) {
        if (closed || aborted || buffer.isEmpty()) {
          return;
        }
        detached = detachBufferLocked();
      }
      dispatch(detached);
    }

    private PendingBatch detachBufferLocked() {
      List<BulkAction> actions = buffer;
      CommitCallback commit = lastBufferedCommit;
      buffer = new ArrayList<>();
      bufferBytes = 0L;
      lastBufferedCommit = null;
      long executionId = nextExecutionId++;
      inFlightCount++;
      if (commit != null) {
        commitTracker.register(executionId, commit);
      }
      return new PendingBatch(executionId, actions);
    }

    private void dispatch(PendingBatch batch) {
      if (concurrentRequests == 0 || workerExecutor == null || concurrencyPermits == null) {
        executeAndComplete(batch);
        return;
      }

      try {
        concurrencyPermits.acquire();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        commitTracker.complete(batch.executionId, false, e);
        decrementInFlight();
        return;
      }

      boolean isAborted;
      synchronized (lock) {
        isAborted = aborted;
      }
      if (isAborted) {
        concurrencyPermits.release();
        decrementInFlight();
        return;
      }

      try {
        workerExecutor.execute(
            () -> {
              try {
                executeAndComplete(batch);
              } finally {
                concurrencyPermits.release();
              }
            });
      } catch (RejectedExecutionException e) {
        concurrencyPermits.release();
        decrementInFlight();
        if (!isAborted()) {
          commitTracker.complete(batch.executionId, false, e);
        }
      }
    }

    private void executeAndComplete(PendingBatch batch) {
      try {
        log.debug(
            "Executing Elasticsearch bulk #{} ({} operations)",
            batch.executionId,
            batch.actions.size());
        bulkClient.executeBulk(batch.actions);
        commitTracker.complete(batch.executionId, true, null);
      } catch (Throwable err) {
        log.warn("Elasticsearch bulk #{} failed", batch.executionId, err);
        commitTracker.complete(batch.executionId, false, err);
      } finally {
        decrementInFlight();
      }
    }

    private void decrementInFlight() {
      synchronized (lock) {
        inFlightCount--;
        lock.notifyAll();
      }
    }

    private boolean isAborted() {
      synchronized (lock) {
        return aborted;
      }
    }

    @Override
    public void close() {
      stopFlushScheduler();

      final PendingBatch remaining;
      synchronized (lock) {
        if (closed) {
          return;
        }
        closed = true;
        remaining = buffer.isEmpty() ? null : detachBufferLocked();
      }

      if (remaining != null) {
        dispatch(remaining);
      }

      synchronized (lock) {
        while (inFlightCount > 0) {
          try {
            lock.wait();
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            break;
          }
        }
      }

      if (workerExecutor != null) {
        workerExecutor.shutdown();
      }
      bulkClient.close();
    }

    @Override
    public void abort() {
      stopFlushScheduler();
      synchronized (lock) {
        aborted = true;
        closed = true;
        buffer.clear();
        bufferBytes = 0L;
        lastBufferedCommit = null;
        lock.notifyAll();
      }
      commitTracker.abort();
      if (workerExecutor != null) {
        workerExecutor.shutdownNow();
      }
      bulkClient.close();
    }

    private void stopFlushScheduler() {
      if (flushTask != null) {
        flushTask.cancel(false);
      }
      if (flushScheduler != null) {
        flushScheduler.shutdownNow();
      }
    }
  }

  private final ElasticsearchAccessor accessor;
  private final DocumentFormatter formatter;
  @VisibleForTesting BulkWriter writer;

  public ElasticsearchWriter(ElasticsearchAccessor accessor) {
    this.accessor = accessor;
    this.formatter = accessor.getDocumentFormatter();
    this.writer = createBulkWriter(accessor);
  }

  @VisibleForTesting
  BulkWriter createBulkWriter(ElasticsearchAccessor accessor) {
    return new HttpBulkWriter(accessor, accessor.createBulkClient());
  }

  @Override
  public URI getUri() {
    return accessor.getUri();
  }

  @Override
  public void rollback() {
    writer.abort();
    writer = createBulkWriter(accessor);
  }

  @Override
  public void write(StreamElement element, long watermark, CommitCallback commitCallback) {
    if (element.isDelete()) {
      if (element.isDeleteWildcard()) {
        log.warn("Wildcard deletes not supported. Got {}", element);
        writer.skip(commitCallback);
      } else {
        addDeleteRequest(element, commitCallback);
      }
    } else {
      addWriteRequest(element, commitCallback);
    }
  }

  private void addDeleteRequest(StreamElement element, CommitCallback commitCallback) {
    BulkAction action = BulkAction.delete(accessor.getIndexName(), toEsKey(element));
    writer.add(action, commitCallback);
  }

  private void addWriteRequest(StreamElement element, CommitCallback commitCallback) {
    String index = accessor.getIndexName();
    String id = toEsKey(element);
    String json = toJson(element);
    BulkAction action =
        accessor.getOpType() == OpType.CREATE
            ? BulkAction.create(index, id, json)
            : BulkAction.index(index, id, json);
    writer.add(action, commitCallback);
  }

  @VisibleForTesting
  String toEsKey(StreamElement element) {
    return formatter.toKey(element);
  }

  @VisibleForTesting
  String toJson(StreamElement element) {
    return formatter.toJson(element);
  }

  @Override
  public void close() {
    try {
      writer.close();
    } catch (IOException e) {
      log.warn("Error closing writer.", e);
      throw new IllegalStateException(e);
    }
  }

  @Override
  public Factory<? extends BulkAttributeWriter> asFactory() {
    final ElasticsearchAccessor accessor = this.accessor;
    return repo -> new ElasticsearchWriter(accessor);
  }
}
