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

import cz.o2.proxima.core.repository.AttributeDescriptor;
import cz.o2.proxima.core.repository.EntityDescriptor;
import cz.o2.proxima.core.repository.Repository;
import cz.o2.proxima.core.repository.TransactionMode;
import cz.o2.proxima.core.repository.TransformationDescriptor;
import cz.o2.proxima.core.repository.TransformationDescriptor.InputTransactionMode;
import cz.o2.proxima.core.storage.StreamElement;
import cz.o2.proxima.core.time.Watermarks;
import cz.o2.proxima.core.transaction.KeyAttribute;
import cz.o2.proxima.core.transaction.KeyAttributes;
import cz.o2.proxima.core.transaction.Response;
import cz.o2.proxima.core.transaction.Response.Flags;
import cz.o2.proxima.core.transaction.State;
import cz.o2.proxima.core.transform.ElementWiseTransformation;
import cz.o2.proxima.core.transform.ElementWiseTransformation.Collector;
import cz.o2.proxima.core.util.ExceptionUtils;
import cz.o2.proxima.core.util.Optionals;
import cz.o2.proxima.core.util.Pair;
import cz.o2.proxima.direct.core.CommitCallback;
import cz.o2.proxima.direct.core.DirectDataOperator;
import cz.o2.proxima.direct.core.OnlineAttributeWriter;
import cz.o2.proxima.direct.core.transform.DirectElementWiseTransform;
import cz.o2.proxima.internal.com.google.common.base.Preconditions;
import jakarta.annotation.Nullable;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/** A {@link OnlineAttributeWriter} that enforces transactions for each write. */
@Slf4j
public class TransactionalOnlineAttributeWriter implements OnlineAttributeWriter {

  public static TransactionalOnlineAttributeWriter of(
      DirectDataOperator direct, OnlineAttributeWriter delegate) {

    return new TransactionalOnlineAttributeWriter(direct, delegate);
  }

  public static TransactionalOnlineAttributeWriter global(DirectDataOperator direct) {
    ClientTransactionManager manager = direct.getClientTransactionManager();
    // write each output to the _transaction.commit, even if there is single output
    return new TransactionalOnlineAttributeWriter(
        direct, Optionals.get(direct.getWriter(manager.getCommitDesc())));
  }

  /** Interface for a transformation to get access to {@link Transaction}. */
  public interface TransactionAware<T extends TransactionAware<T>> {
    Transaction currentTransaction();

    T withTransaction(Transaction transaction);
  }

  /**
   * Base class for enforcing constraints on outputs of transaction (e.g. unique constraints).
   * Extend this class to do any application-specific validation of to-be-committed outputs of a
   * transaction.
   */
  public abstract static class TransactionValidator
      implements DirectElementWiseTransform, TransactionAware<TransactionValidator>, Cloneable {

    private transient Transaction transaction;

    @Override
    public final Transaction currentTransaction() {
      return Objects.requireNonNull(transaction);
    }

    @Override
    public TransactionValidator withTransaction(Transaction transaction) {
      TransactionValidator res =
          ExceptionUtils.uncheckedFactory(() -> (TransactionValidator) super.clone());
      res.transaction = Objects.requireNonNull(transaction);
      return res;
    }

    @Override
    public void setup(
        Repository repo, DirectDataOperator directDataOperator, Map<String, Object> cfg) {
      // nop
    }

    @Override
    public final void transform(StreamElement input, CommitCallback commit) {
      try {
        validate(input, currentTransaction());
        commit.commit(true, null);
      } catch (Throwable err) {
        commit.commit(false, err);
      }
    }

    /**
     * Validate the input element. Use provided {@link Transaction} to add new inputs (if any). MUST
     * NOT call {@link Transaction#commitWrite}.
     *
     * @param element the input stream element to transform
     * @throws TransactionPreconditionFailedException if any precondition for a transaction fails.
     */
    public abstract void validate(StreamElement element, Transaction transaction)
        throws TransactionPreconditionFailedException, TransactionRejectedException;
  }

  public static class TransactionPreconditionFailedException extends RuntimeException {
    public TransactionPreconditionFailedException(String message) {
      super(message);
    }
  }

  @Getter
  public static class TransactionRejectedException extends Exception {
    private final String transactionId;
    private final Response.Flags responseFlags;

    public TransactionRejectedException(String transactionId, Response.Flags flags) {
      this(transactionId, flags, null);
    }

    public TransactionRejectedException(
        String transactionId, Response.Flags flags, Throwable cause) {
      super(
          String.format(
              "Transaction %s rejected with flags %s. Please restart the transaction.",
              transactionId, flags),
          cause);
      this.transactionId = transactionId;
      this.responseFlags = flags;
    }
  }

  /**
   * This exception might be thrown in place of {@link TransactionRejectedException} where from
   * {@link TransactionAware} transformations where the {@link
   * ElementWiseTransformation#apply(StreamElement, Collector)} does not allow for throwing checked
   * exceptions directly.
   */
  public static class TransactionRejectedRuntimeException extends RuntimeException {
    public TransactionRejectedRuntimeException(TransactionRejectedException wrap) {
      super(wrap.getMessage(), wrap);
    }
  }

  public class Transaction implements AutoCloseable {

    @Getter private final String transactionId;
    private boolean commitAttempted = false;
    @Getter private State.Flags state;
    @Getter private long sequentialId = -1L;
    @Getter private long stamp = Long.MIN_VALUE;
    private final List<CompletableFuture<?>> runningUpdates =
        Collections.synchronizedList(new ArrayList<>());
    private final List<Throwable> exceptions = Collections.synchronizedList(new ArrayList<>());

    private Transaction(String transactionId) {
      this.transactionId = transactionId;
      this.state = State.Flags.UNKNOWN;
    }

    void beginGlobal() {
      Preconditions.checkArgument(
          !globalKeyAttributes.isEmpty(), "Cannot resolve global transactional attributes.");
      update(globalKeyAttributes);
    }

    public void update(List<KeyAttribute> addedInputs) {
      final CompletableFuture<Response> future;
      switch (state) {
        case UNKNOWN:
          future = manager.begin(transactionId, addedInputs);
          // update to open, though technically will be open after receiving response
          state = State.Flags.OPEN;
          break;
        case OPEN:
          future = manager.updateTransaction(transactionId, addedInputs);
          break;
        case COMMITTED:
          future =
              CompletableFuture.failedFuture(
                  new TransactionRejectedException(transactionId, Flags.DUPLICATE));
          break;
        default:
          future =
              CompletableFuture.failedFuture(
                  new TransactionRejectedException(transactionId, Flags.ABORTED));
      }
      synchronized (runningUpdates) {
        // wait for receiving the response
        runningUpdates.add(future);
        // and for processing it
        runningUpdates.add(
            future.whenComplete(
                (response, exc) -> {
                  runningUpdates.remove(future);
                  processArrivedResponse(response, exc);
                }));
      }
    }

    public void commitWrite(List<StreamElement> outputs, CommitCallback callback) {
      commitAttempted = true;
      if (state == State.Flags.UNKNOWN) {
        beginGlobal();
      }
      waitForInFlight()
          .thenCompose(ign -> runTransforms(outputs))
          .handle(Pair::of)
          .thenCompose(
              res -> {
                if (res.getSecond() != null) {
                  return handleTransformError(res.getSecond());
                }
                // need to wait for any requests added during possible transforms
                return waitForInFlight(res.getFirst())
                    .thenCompose(this::sendCommitRequest)
                    .thenCompose(this::handleCommitResponse);
              })
          .completeOnTimeout(
              false, manager.getCfg().getTransactionTimeoutMs(), TimeUnit.MILLISECONDS)
          .whenComplete(
              (finished, err) -> {
                log.info(
                    "Transaction {} commit result: {}, {}", transactionId, finished, (Object) err);
                if (err instanceof CompletionException && err.getCause() != null) {
                  callback.commit(false, err.getCause());
                } else if (Boolean.TRUE.equals(finished)) {
                  callback.commit(err == null, err);
                } else {
                  // timeout
                  callback.commit(
                      false, new TransactionRejectedException(transactionId, Flags.ABORTED));
                }
              });
    }

    private CompletableFuture<Boolean> handleTransformError(Throwable err) {
      Throwable cause =
          err instanceof CompletionException && err.getCause() != null ? err.getCause() : err;
      if (cause instanceof TransactionRejectedException) {
        return CompletableFuture.failedFuture(cause);
      }
      if (cause instanceof TransactionRejectedRuntimeException) {
        return CompletableFuture.failedFuture(unwrapRejected(cause));
      }
      if (cause instanceof RuntimeException) {
        return tryCommitAsync()
            .thenCompose(
                ign ->
                    rollback()
                        .handle(
                            (r, rollbackErr) -> {
                              if (rollbackErr != null) {
                                cause.addSuppressed(
                                    rollbackErr instanceof CompletionException
                                            && rollbackErr.getCause() != null
                                        ? rollbackErr.getCause()
                                        : rollbackErr);
                              }
                              return null;
                            })
                        .thenCompose(r -> CompletableFuture.failedFuture(cause)));
      }
      if (state == State.Flags.OPEN) {
        rollback();
      }
      return CompletableFuture.failedFuture(cause);
    }

    private CompletableFuture<Void> tryCommitAsync() {
      if (state == State.Flags.UNKNOWN) {
        return CompletableFuture.completedFuture(null);
      }
      return waitForInFlight()
          .thenCompose(ign -> sendTryCommitRequest())
          .thenCompose(this::handleTryCommitResponse);
    }

    private CompletableFuture<Collection<StreamElement>> waitForInFlight() {
      return waitForInFlight(null);
    }

    private <T> CompletableFuture<T> waitForInFlight(@Nullable T result) {
      synchronized (runningUpdates) {
        CompletableFuture<?>[] futures = runningUpdates.toArray(new CompletableFuture<?>[] {});
        runningUpdates.clear();
        return CompletableFuture.allOf(futures).thenApply(ign -> result);
      }
    }

    private CompletableFuture<Collection<StreamElement>> runTransforms(
        List<StreamElement> outputs) {

      if (state != State.Flags.OPEN) {
        return CompletableFuture.failedFuture(
            new TransactionRejectedException(
                transactionId, state == State.Flags.COMMITTED ? Flags.DUPLICATE : Flags.ABORTED));
      }
      List<StreamElement> injected =
          outputs.stream().map(this::injectSequenceIdAndStamp).collect(Collectors.toList());
      return applyTransforms(injected);
    }

    private CompletableFuture<Response> sendCommitRequest(Collection<StreamElement> transformed) {
      synchronized (runningUpdates) {
        Preconditions.checkState(
            runningUpdates.stream().allMatch(CompletableFuture::isDone),
            "Expected processed running updates, got %s",
            runningUpdates);
        runningUpdates.clear();
      }
      if (state != State.Flags.OPEN) {
        if (state != State.Flags.COMMITTED) {
          return CompletableFuture.completedFuture(Response.empty().aborted());
        }
        return CompletableFuture.completedFuture(Response.empty().duplicate(sequentialId));
      }
      log.debug("Sending commit request for transformed elements {}", transformed);
      return manager.commit(transactionId, transformed);
    }

    private CompletableFuture<Response> sendTryCommitRequest() {
      synchronized (runningUpdates) {
        Preconditions.checkState(
            runningUpdates.stream().allMatch(CompletableFuture::isDone),
            "Expected processed running updates, got %s",
            runningUpdates);
        runningUpdates.clear();
      }
      if (state != State.Flags.OPEN) {
        if (state != State.Flags.COMMITTED) {
          return CompletableFuture.completedFuture(Response.empty().aborted());
        }
        return CompletableFuture.completedFuture(Response.empty().duplicate(sequentialId));
      }
      log.debug("Sending try-commit request for transaction {}", transactionId);
      return manager.tryCommit(transactionId);
    }

    private CompletableFuture<Boolean> handleCommitResponse(Response response) {
      if (response.getFlags() != Flags.COMMITTED) {
        state = response.getFlags() == Flags.ABORTED ? State.Flags.ABORTED : State.Flags.UNKNOWN;
        return CompletableFuture.failedFuture(
            new TransactionRejectedException(transactionId, response.getFlags()));
      }
      state = State.Flags.COMMITTED;
      return CompletableFuture.completedFuture(true);
    }

    private CompletableFuture<Void> handleTryCommitResponse(Response response) {
      if (response.getFlags() != Flags.UPDATED) {
        state =
            response.getFlags() == Flags.ABORTED
                ? State.Flags.ABORTED
                : response.getFlags() == Flags.DUPLICATE
                    ? State.Flags.COMMITTED
                    : State.Flags.UNKNOWN;
        return CompletableFuture.failedFuture(
            new TransactionRejectedException(transactionId, response.getFlags()));
      }
      return CompletableFuture.completedFuture(null);
    }

    private void processArrivedResponse(@Nullable Response response, @Nullable Throwable err) {
      log.debug("Processing response {} for transaction {}", response, transactionId);
      if (err != null) {
        TransactionRejectedException thrown =
            new TransactionRejectedException(transactionId, Flags.ABORTED);
        thrown.addSuppressed(err);
        exceptions.add(thrown);
        state = State.Flags.ABORTED;
      }
      if (state == State.Flags.ABORTED || state == State.Flags.COMMITTED) {
        return;
      }
      Objects.requireNonNull(response);
      if (response.getFlags() == Flags.ABORTED || response.getFlags() == Flags.DUPLICATE) {
        if (response.getFlags() == Flags.ABORTED) {
          state = State.Flags.ABORTED;
          exceptions.add(new TransactionRejectedException(transactionId, response.getFlags()));
        } else {
          state = State.Flags.COMMITTED;
        }
        return;
      }
      if (state == State.Flags.UNKNOWN
          && (response.getFlags() == Flags.UPDATED || response.getFlags() == Flags.OPEN)) {
        state = State.Flags.OPEN;
      }
      if (response.hasSequenceId()) {
        Preconditions.checkState(
            sequentialId == -1 || sequentialId == response.getSeqId(),
            "Updated sequence ID from %s to %s. That is a bug in proxima's transactions.",
            sequentialId,
            response.getSeqId());
        sequentialId = response.getSeqId();
        log.debug("Assigned sequence ID {} for transaction {}", sequentialId, transactionId);
      }
      if (response.hasStamp()) {
        Preconditions.checkState(
            stamp == Long.MIN_VALUE || stamp == response.getStamp(),
            "Updated stamp from %s to %s. That is a bug in proxima's transactions.",
            stamp,
            response.getStamp());
        stamp = response.getStamp();
      }
    }

    private CompletableFuture<Collection<StreamElement>> applyTransforms(
        List<StreamElement> outputs) {
      Set<StreamElement> elements = new HashSet<>();
      List<StreamElement> currentElements = outputs;
      List<CompletableFuture<?>> futures = new ArrayList<>();
      do {
        List<StreamElement> newElements = new ArrayList<>();
        for (StreamElement el : currentElements) {
          if (elements.add(el)) {
            List<TransformationDescriptor> applicableTransforms =
                attributeTransforms.get(el.getAttributeDescriptor());
            if (applicableTransforms != null) {
              applicableTransforms.stream()
                  .filter(t -> !(t.getTransformation() instanceof TransactionValidator))
                  .filter(t -> t.getFilter().apply(el))
                  .forEach(td -> futures.add(applyTransform(newElements, el, td)));
            }
          }
        }
        currentElements = newElements;
      } while (!currentElements.isEmpty());
      futures.addAll(applyValidations(elements));
      return CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[] {}))
          .thenApply(ign -> elements);
    }

    private List<CompletableFuture<?>> applyValidations(Iterable<StreamElement> elements) {
      for (StreamElement el : elements) {
        @Nullable
        List<TransformationDescriptor> applicableTransforms =
            attributeTransforms.get(el.getAttributeDescriptor());
        if (applicableTransforms != null) {
          return applicableTransforms.stream()
              .filter(t -> t.getTransformation() instanceof TransactionValidator)
              .filter(t -> t.getFilter().apply(el))
              .map(td -> applyTransform(Collections.emptyList(), el, td))
              .collect(Collectors.toList());
        }
      }
      return Collections.emptyList();
    }

    private CompletableFuture<Void> applyTransform(
        List<StreamElement> newElements, StreamElement el, TransformationDescriptor td) {

      if (td.getTransformation() instanceof TransactionValidator) {
        TransactionValidator transform =
            ((TransactionValidator) td.getTransformation()).withTransaction(this);
        CompletableFuture<Void> res = new CompletableFuture<>();
        transform.transform(
            el,
            (succ, exc) -> {
              if (exc != null) {
                res.completeExceptionally(exc);
              } else {
                res.complete(null);
              }
            });
        return res;
      }
      ElementWiseTransformation transform = td.getTransformation().asElementWiseTransform();
      if (transform instanceof TransactionAware) {
        @SuppressWarnings("unchecked")
        TransactionAware<? extends ElementWiseTransformation> awareTransform =
            (TransactionAware<? extends ElementWiseTransformation>) transform;
        transform = awareTransform.withTransaction(this);
      }
      int currentSize = newElements.size();
      int add =
          transform.apply(
              el, transformed -> newElements.add(injectSequenceIdAndStamp(transformed)));
      Preconditions.checkState(
          newElements.size() == currentSize + add,
          "Transformation %s is asynchronous which is not currently supported in transaction mode.",
          transform.getClass());
      return CompletableFuture.completedFuture(null);
    }

    private StreamElement injectSequenceIdAndStamp(StreamElement in) {

      Preconditions.checkState(
          sequentialId > 0, "Invalid sequence ID %s for %s", sequentialId, transactionId);
      Preconditions.checkArgument(!in.isDeleteWildcard(), "Wildcard deletes not yet supported");

      return StreamElement.upsert(
          in.getEntityDescriptor(),
          in.getAttributeDescriptor(),
          sequentialId,
          in.getKey(),
          in.getAttribute(),
          stamp,
          in.getValue());
    }

    @Override
    public void close() {
      if (state == State.Flags.OPEN && !commitAttempted) {
        rollback();
      }
    }

    public CompletableFuture<Void> rollback() {
      state = State.Flags.ABORTED;
      return manager.rollback(transactionId).thenApply(r -> null);
    }

    /**
     * Verify that all inputs registered in this transaction are still up-to-date without committing
     * any outputs. If a conflict is detected or the transaction is already rejected, throws {@link
     * TransactionRejectedException}. If no inputs were registered ({@link State.Flags#UNKNOWN}) or
     * a commit was already attempted, this is a no-op.
     *
     * @throws TransactionRejectedException if the transaction is out-of-sync, rejected, or timed
     *     out
     */
    public void tryCommit() throws TransactionRejectedException {
      if (state == State.Flags.UNKNOWN || commitAttempted) {
        return;
      }
      try {
        tryCommitAsync().get(manager.getCfg().getTransactionTimeoutMs(), TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new TransactionRejectedException(getTransactionId(), Flags.ABORTED, e);
      } catch (TimeoutException e) {
        throw new TransactionRejectedException(getTransactionId(), Flags.ABORTED, e);
      } catch (ExecutionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof TransactionRejectedException) {
          throw (TransactionRejectedException) cause;
        }
        if (cause instanceof RuntimeException) {
          throw (RuntimeException) cause;
        }
        if (cause instanceof Error) {
          throw (Error) cause;
        }
        throw new TransactionRejectedException(
            getTransactionId(), Flags.ABORTED, cause != null ? cause : e);
      }
    }

    private TransactionRejectedException unwrapRejected(Throwable err) {
      if (err.getCause() instanceof TransactionRejectedException) {
        return (TransactionRejectedException) err.getCause();
      }
      return new TransactionRejectedException(transactionId, Flags.ABORTED, err);
    }

    public void sync() throws TransactionRejectedException {
      try {
        waitForInFlight().get(manager.getCfg().getSyncTimeoutMs(), TimeUnit.MILLISECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new TransactionRejectedException(getTransactionId(), Flags.ABORTED);
      } catch (ExecutionException | TimeoutException e) {
        if (e.getCause() instanceof TransactionRejectedException) {
          throw (TransactionRejectedException) e.getCause();
        }
        if (e.getCause() != null) {
          throw new TransactionRejectedException(getTransactionId(), Flags.ABORTED, e.getCause());
        } else {
          throw new TransactionRejectedException(getTransactionId(), Flags.ABORTED, e);
        }
      }
    }
  }

  /**
   * Scoped transaction handle passed to user code in {@link #call(TransactionFunction)} / {@link
   * #run(TransactionConsumer)}. Stages outputs until commit so that any {@link RuntimeException}
   * thrown by user code can be verified with {@link Transaction#tryCommit()} without committing
   * outputs. Any reads that preconditions depend on must be registered via {@link #update(List)}
   * before throwing.
   */
  public static class BufferedTransaction {

    private final Transaction delegate;
    private final List<StreamElement> outputs = new ArrayList<>();

    private BufferedTransaction(Transaction delegate) {
      this.delegate = delegate;
    }

    public String getTransactionId() {
      return delegate.getTransactionId();
    }

    public State.Flags getState() {
      return delegate.getState();
    }

    public long getSequentialId() {
      return delegate.getSequentialId();
    }

    public long getStamp() {
      return delegate.getStamp();
    }

    public void update(List<KeyAttribute> addedInputs) {
      delegate.update(addedInputs);
    }

    public void sync() throws TransactionRejectedException {
      delegate.sync();
    }

    public void tryCommit() throws TransactionRejectedException {
      delegate.tryCommit();
    }

    public void write(StreamElement element) {
      outputs.add(Objects.requireNonNull(element));
    }

    public void addOutputs(Collection<StreamElement> elements) {
      outputs.addAll(Objects.requireNonNull(elements));
    }

    public void clearOutputs() {
      outputs.clear();
    }

    List<StreamElement> getOutputs() {
      return outputs;
    }
  }

  @FunctionalInterface
  public interface TransactionFunction<R> {
    R apply(BufferedTransaction transaction) throws TransactionRejectedException;
  }

  @FunctionalInterface
  public interface TransactionConsumer {
    void accept(BufferedTransaction transaction) throws TransactionRejectedException;
  }

  @Getter private final OnlineAttributeWriter delegate;
  private final ClientTransactionManager manager;
  private final List<KeyAttribute> globalKeyAttributes;
  private final Map<AttributeDescriptor<?>, List<TransformationDescriptor>> attributeTransforms;

  private TransactionalOnlineAttributeWriter(
      DirectDataOperator direct, OnlineAttributeWriter delegate) {

    this.delegate = delegate;
    this.manager = direct.getClientTransactionManager();
    // FIXME: this should be removed and resolved automatically as empty input
    // to be fixed in https://github.com/O2-Czech-Republic/proxima-platform/issues/216
    this.globalKeyAttributes = getAttributesWithGlobalTransactionMode(direct);
    attributeTransforms =
        direct.getRepository().getTransformations().values().stream()
            .filter(d -> d.getInputTransactionMode() == InputTransactionMode.TRANSACTIONAL)
            .flatMap(t -> t.getAttributes().stream().map(a -> Pair.of(a, t)))
            .collect(
                Collectors.groupingBy(
                    Pair::getFirst, Collectors.mapping(Pair::getSecond, Collectors.toList())));
  }

  private List<KeyAttribute> getAttributesWithGlobalTransactionMode(DirectDataOperator direct) {
    return direct
        .getRepository()
        .getAllEntities()
        .filter(EntityDescriptor::isTransactional)
        .flatMap(
            e ->
                e.getAllAttributes().stream()
                    .filter(a -> a.getTransactionMode() == TransactionMode.ALL)
                    .map(a -> Pair.of(e, a)))
        .map(
            p ->
                p.getSecond().isWildcard()
                    ? KeyAttributes.ofAttributeDescriptor(
                        p.getFirst(),
                        "dummy-" + p.getSecond().hashCode(),
                        p.getSecond(),
                        Long.MAX_VALUE,
                        String.valueOf(p.getFirst().hashCode()))
                    : KeyAttributes.ofAttributeDescriptor(
                        p.getFirst(),
                        "dummy-" + p.getSecond().hashCode(),
                        p.getSecond(),
                        Long.MAX_VALUE))
        .collect(Collectors.toList());
  }

  @Override
  public URI getUri() {
    return delegate.getUri();
  }

  @Override
  public synchronized void close() {
    manager.close();
    delegate.close();
  }

  @Override
  public synchronized void write(StreamElement data, CommitCallback statusCallback) {
    // this means start transaction with the single KeyAttribute as input and then
    // commit that transaction right away
    try (Transaction t = begin()) {
      @Nullable
      String suffix =
          data.getAttributeDescriptor().isWildcard()
              ? data.getAttribute()
                  .substring(data.getAttributeDescriptor().toAttributePrefix().length())
              : null;
      KeyAttribute outputKeyAttribute =
          KeyAttributes.ofAttributeDescriptor(
              data.getEntityDescriptor(),
              data.getKey(),
              data.getAttributeDescriptor(),
              Watermarks.MAX_WATERMARK,
              suffix);
      t.update(Collections.singletonList(outputKeyAttribute));
      t.commitWrite(Collections.singletonList(data), statusCallback);
    } catch (Throwable e) {
      statusCallback.commit(false, e);
    }
  }

  @Override
  public Factory<? extends OnlineAttributeWriter> asFactory() {
    Factory<? extends OnlineAttributeWriter> delegateFactory = delegate.asFactory();
    return repo ->
        new TransactionalOnlineAttributeWriter(
            repo.getOrCreateOperator(DirectDataOperator.class), delegateFactory.apply(repo));
  }

  @Override
  public boolean isTransactional() {
    return true;
  }

  @Override
  public TransactionalOnlineAttributeWriter transactional() {
    return this;
  }

  public Transaction begin() {
    return begin(UUID.randomUUID().toString());
  }

  public Transaction begin(String transactionId) {
    return new Transaction(transactionId);
  }

  /**
   * Execute {@code body} inside a transaction with a generated transaction ID. If {@code body}
   * throws a {@link RuntimeException}, verifies via {@link Transaction#tryCommit()} whether the
   * read data was up-to-date: throws {@link TransactionRejectedException} if out-of-sync, otherwise
   * rolls back and rethrows the original {@link RuntimeException}.
   */
  public <R> R call(TransactionFunction<R> body) throws TransactionRejectedException {
    return call(UUID.randomUUID().toString(), body);
  }

  /**
   * Execute {@code body} inside a transaction with the given {@code transactionId}. If {@code body}
   * throws a {@link RuntimeException}, verifies via {@link Transaction#tryCommit()} whether the
   * read data was up-to-date: throws {@link TransactionRejectedException} if out-of-sync, otherwise
   * rolls back and rethrows the original {@link RuntimeException}.
   */
  public <R> R call(String transactionId, TransactionFunction<R> body)
      throws TransactionRejectedException {
    try (Transaction t = begin(transactionId)) {
      BufferedTransaction scope = new BufferedTransaction(t);
      try {
        R result = body.apply(scope);
        if (t.getState() != State.Flags.UNKNOWN || !scope.getOutputs().isEmpty()) {
          commitSync(t, scope.getOutputs());
        }
        return result;
      } catch (TransactionRejectedException e) {
        throw e;
      } catch (TransactionRejectedRuntimeException e) {
        throw t.unwrapRejected(e);
      } catch (RuntimeException e) {
        scope.clearOutputs();
        if (t.getState() != State.Flags.UNKNOWN && !t.commitAttempted) {
          t.tryCommit();
          rollbackSync(t, e);
        }
        throw e;
      }
    }
  }

  public void run(TransactionConsumer body) throws TransactionRejectedException {
    run(UUID.randomUUID().toString(), body);
  }

  public void run(String transactionId, TransactionConsumer body)
      throws TransactionRejectedException {
    call(
        transactionId,
        t -> {
          body.accept(t);
          return null;
        });
  }

  private void commitSync(Transaction t, List<StreamElement> outputs)
      throws TransactionRejectedException {
    CompletableFuture<Void> res = new CompletableFuture<>();
    t.commitWrite(
        outputs,
        (succ, exc) -> {
          if (exc != null) {
            res.completeExceptionally(exc);
          } else if (succ) {
            res.complete(null);
          } else {
            res.completeExceptionally(
                new TransactionRejectedException(t.getTransactionId(), Flags.ABORTED));
          }
        });
    try {
      res.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new TransactionRejectedException(t.getTransactionId(), Flags.ABORTED, e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof TransactionRejectedException) {
        throw (TransactionRejectedException) cause;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new IllegalStateException(
          "Unexpected error committing transaction " + t.getTransactionId(), cause);
    }
  }

  private void rollbackSync(Transaction t, Throwable original) {
    try {
      t.rollback().get(manager.getCfg().getSyncTimeoutMs(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      original.addSuppressed(e);
    } catch (ExecutionException | TimeoutException e) {
      original.addSuppressed(e.getCause() != null ? e.getCause() : e);
    }
  }
}
