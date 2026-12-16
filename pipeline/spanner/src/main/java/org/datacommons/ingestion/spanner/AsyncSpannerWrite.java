// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.datacommons.ingestion.spanner;

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.KeyRange;
import com.google.cloud.spanner.KeySet;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.Options.RpcPriority;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Value;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
import org.apache.beam.sdk.io.gcp.spanner.SpannerAccessor;
import org.apache.beam.sdk.io.gcp.spanner.SpannerConfig;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Bounded asynchronous Spanner writer for PK-sorted {@link MutationGroup} streams.
 *
 * <p>Unlike {@link org.apache.beam.sdk.io.gcp.spanner.SpannerIO#write()}, which buffers up to
 * {@code groupingFactor * batchSizeBytes} per thread and writes synchronously one commit at a time,
 * this transform streams pre-sorted {@link MutationGroup}s directly into sized commit batches and
 * pipelines up to {@code maxInFlight} concurrent {@code writeAtLeastOnceWithOptions} commits per
 * worker thread.
 *
 * <p>Guarantees:
 *
 * <ul>
 *   <li>Atomic {@link MutationGroup}s are never split across commits (preserving co-located parent
 *       {@code TimeSeries} + child {@code Observation} atomicity).
 *   <li>Concurrency is strictly bounded by a per-instance {@link Semaphore} of {@code maxInFlight}
 *       permits (clamped to 1 when targeting the Cloud Spanner Emulator).
 *   <li>{@code @FinishBundle} flushes buffered mutations and waits for every in-flight commit in
 *       the bundle to settle before returning, throwing immediately if any async write failed so
 *       Beam never acks a bundle with failed or pending writes.
 *   <li>Beam metrics ({@code spanner_write_success}, {@code mutation_groups_write_success}, {@code
 *       spanner_write_failures}, {@code spanner_write_latency_ms}) are drained on the Beam worker
 *       thread so they are always attributed to the active {@code MetricsContainer}.
 * </ul>
 */
public class AsyncSpannerWrite extends PTransform<PCollection<MutationGroup>, PCollection<Void>> {
  private static final Logger LOGGER = LoggerFactory.getLogger(AsyncSpannerWrite.class);

  public static final int DEFAULT_MAX_BATCH_ROWS = 2000;
  public static final int DEFAULT_MAX_BATCH_MUTATIONS = 5000;
  public static final long DEFAULT_MAX_BATCH_BYTES = 1024L * 1024L;
  public static final int DEFAULT_MAX_IN_FLIGHT = 2;

  private static final int MAX_TRANSIENT_RETRIES = 10;
  private static final long INITIAL_RETRY_BACKOFF_MS = 100L;
  private static final long MAX_RETRY_BACKOFF_MS = 10_000L;

  /** Package-private sleep seam for deterministic backoff unit tests. */
  @FunctionalInterface
  interface Sleeper extends Serializable {
    void sleep(long millis) throws InterruptedException;
  }

  private static final Sleeper DEFAULT_SLEEPER = Thread::sleep;

  private final SpannerConfig spannerConfig;
  private final int maxBatchRows;
  private final int maxBatchMutations;
  private final long maxBatchBytes;
  private final int maxInFlight;
  private final BatchWriterFactory writerFactory;

  /** Package-private seam for unit tests to inject a mock or fake writer. */
  interface BatchWriter extends AutoCloseable {
    void writeBatch(List<Mutation> mutations);

    @Override
    void close();
  }

  /** Serializable factory creating a {@link BatchWriter} in {@code @Setup}. */
  interface BatchWriterFactory extends Serializable {
    BatchWriter create(SpannerConfig config);
  }

  private static final class SpannerAccessorBatchWriterFactory implements BatchWriterFactory {
    @Override
    public BatchWriter create(SpannerConfig config) {
      SpannerAccessor accessor = SpannerAccessor.getOrCreate(config);
      DatabaseClient dbClient = accessor.getDatabaseClient();
      RpcPriority priority =
          (config.getRpcPriority() != null && config.getRpcPriority().get() != null)
              ? config.getRpcPriority().get()
              : RpcPriority.LOW;
      Options.TransactionOption priorityOption = Options.priority(priority);
      return new BatchWriter() {
        @Override
        public void writeBatch(List<Mutation> mutations) {
          dbClient.writeAtLeastOnceWithOptions(mutations, priorityOption);
        }

        @Override
        public void close() {
          accessor.close();
        }
      };
    }
  }

  private AsyncSpannerWrite(Builder builder) {
    if (builder.spannerConfig == null) {
      throw new IllegalArgumentException("spannerConfig is required");
    }
    if (builder.maxBatchRows <= 0) {
      throw new IllegalArgumentException("maxBatchRows must be > 0");
    }
    if (builder.maxBatchMutations <= 0) {
      throw new IllegalArgumentException("maxBatchMutations must be > 0");
    }
    if (builder.maxBatchBytes <= 0) {
      throw new IllegalArgumentException("maxBatchBytes must be > 0");
    }
    if (builder.maxInFlight <= 0) {
      throw new IllegalArgumentException("maxInFlight must be > 0");
    }
    this.spannerConfig = builder.spannerConfig;
    this.maxBatchRows = builder.maxBatchRows;
    this.maxBatchMutations = builder.maxBatchMutations;
    this.maxBatchBytes = builder.maxBatchBytes;
    this.maxInFlight = builder.maxInFlight;
    this.writerFactory =
        builder.writerFactory != null
            ? builder.writerFactory
            : new SpannerAccessorBatchWriterFactory();
  }

  public static Builder builder() {
    return new Builder();
  }

  public int getMaxBatchRows() {
    return maxBatchRows;
  }

  public int getMaxBatchMutations() {
    return maxBatchMutations;
  }

  public long getMaxBatchBytes() {
    return maxBatchBytes;
  }

  public int getMaxInFlight() {
    return maxInFlight;
  }

  @Override
  public PCollection<Void> expand(PCollection<MutationGroup> input) {
    return input.apply(
        "AsyncWriteToSpanner",
        ParDo.of(
            new AsyncWriteFn(
                spannerConfig,
                maxBatchRows,
                maxBatchMutations,
                maxBatchBytes,
                maxInFlight,
                writerFactory)));
  }

  /** Estimates the Spanner mutation (cell) count for a {@link MutationGroup}. */
  static int estimateMutationCount(MutationGroup group) {
    int count = estimateMutationCount(group.primary());
    for (Mutation m : group.attached()) {
      count += estimateMutationCount(m);
    }
    return count;
  }

  /** Estimates the Spanner mutation (cell) count for a single {@link Mutation}. */
  static int estimateMutationCount(Mutation m) {
    if (m.getOperation() == Mutation.Op.DELETE) {
      int keys = 0;
      KeySet keySet = m.getKeySet();
      if (keySet != null) {
        for (Key ignored : keySet.getKeys()) {
          keys++;
        }
        for (KeyRange ignored : keySet.getRanges()) {
          keys++;
        }
      }
      return Math.max(1, keys);
    }
    int cols = 0;
    for (String ignored : m.getColumns()) {
      cols++;
    }
    return Math.max(1, cols);
  }

  /** Estimates serialized payload size in bytes for a {@link MutationGroup}. */
  static long estimateMutationGroupBytes(MutationGroup group) {
    long bytes = estimateMutationBytes(group.primary());
    for (Mutation m : group.attached()) {
      bytes += estimateMutationBytes(m);
    }
    return bytes;
  }

  /** Estimates serialized payload size in bytes for a single {@link Mutation}. */
  static long estimateMutationBytes(Mutation m) {
    long bytes = 32L; // fixed per-mutation proto overhead
    if (m.getTable() != null) {
      bytes += m.getTable().length();
    }
    if (m.getOperation() == Mutation.Op.DELETE) {
      KeySet keySet = m.getKeySet();
      if (keySet != null) {
        for (Key key : keySet.getKeys()) {
          bytes += estimateKeyBytes(key);
        }
        for (KeyRange range : keySet.getRanges()) {
          bytes += estimateKeyBytes(range.getStart()) + estimateKeyBytes(range.getEnd());
        }
      }
      return bytes;
    }
    for (String col : m.getColumns()) {
      bytes += col.length();
    }
    for (Value val : m.getValues()) {
      bytes += estimateValueBytes(val);
    }
    return bytes;
  }

  private static long estimateKeyBytes(Key key) {
    if (key == null) {
      return 0L;
    }
    long bytes = 16L;
    for (Object part : key.getParts()) {
      if (part instanceof String) {
        bytes += ((String) part).length();
      } else if (part != null) {
        bytes += 8L;
      }
    }
    return bytes;
  }

  private static long estimateValueBytes(Value val) {
    if (val == null || val.isNull()) {
      return 8L;
    }
    Type type = val.getType();
    if (type == null) {
      return 8L;
    }
    switch (type.getCode()) {
      case BOOL:
        return 1L;
      case INT64:
      case FLOAT64:
      case FLOAT32:
      case TIMESTAMP:
      case DATE:
        return 8L;
      case STRING:
        return val.getString().length();
      case JSON:
        return val.getJson().length();
      case BYTES:
        return val.getBytes().length();
      case ARRAY:
        return estimateArrayValueBytes(val, type.getArrayElementType());
      default:
        return 16L;
    }
  }

  private static long estimateArrayValueBytes(Value val, Type elemType) {
    if (elemType == null) {
      return 16L;
    }
    switch (elemType.getCode()) {
      case STRING:
        long sum = 8L;
        for (String s : val.getStringArray()) {
          sum += (s == null ? 4L : s.length());
        }
        return sum;
      case BYTES:
        long bSum = 8L;
        for (com.google.cloud.ByteArray ba : val.getBytesArray()) {
          bSum += (ba == null ? 4L : ba.length());
        }
        return bSum;
      case INT64:
        return 8L * val.getInt64Array().size();
      case FLOAT64:
        return 8L * val.getFloat64Array().size();
      case BOOL:
        return val.getBoolArray().size();
      default:
        return 32L;
    }
  }

  private static boolean isEmulator(SpannerConfig config) {
    if (config.getEmulatorHost() == null || !config.getEmulatorHost().isAccessible()) {
      return false;
    }
    String host = config.getEmulatorHost().get();
    return host != null && !host.trim().isEmpty();
  }

  static final class AsyncWriteFn extends DoFn<MutationGroup, Void> {
    private final SpannerConfig spannerConfig;
    private final int maxBatchRows;
    private final int maxBatchMutations;
    private final long maxBatchBytes;
    private final int maxInFlight;
    private final BatchWriterFactory writerFactory;
    private final Sleeper sleeper;

    private final Counter spannerWriteSuccess =
        Metrics.counter(AsyncSpannerWrite.class, "spanner_write_success");
    private final Counter mutationGroupsWriteSuccess =
        Metrics.counter(AsyncSpannerWrite.class, "mutation_groups_write_success");
    private final Counter spannerWriteFailures =
        Metrics.counter(AsyncSpannerWrite.class, "spanner_write_failures");
    private final Distribution spannerWriteLatencyMs =
        Metrics.distribution(AsyncSpannerWrite.class, "spanner_write_latency_ms");

    private transient BatchWriter writer;
    private transient ExecutorService executor;
    private transient Semaphore permits;
    private transient int effectiveMaxInFlight;

    // Per-bundle state (accessed on the Beam worker thread, except shared atomics/queue)
    private transient List<Mutation> buffer;
    private transient int bufferedGroups;
    private transient long bufferedRows;
    private transient int bufferedMutations;
    private transient long bufferedBytes;
    private transient List<CompletableFuture<Void>> inFlightFutures;
    private transient AtomicReference<Throwable> firstError;
    private transient AtomicLong pendingSuccessBatches;
    private transient AtomicLong pendingSuccessGroups;
    private transient AtomicLong pendingFailureBatches;
    private transient ConcurrentLinkedQueue<Long> pendingLatenciesMs;

    AsyncWriteFn(
        SpannerConfig spannerConfig,
        int maxBatchRows,
        int maxBatchMutations,
        long maxBatchBytes,
        int maxInFlight,
        BatchWriterFactory writerFactory) {
      this(
          spannerConfig,
          maxBatchRows,
          maxBatchMutations,
          maxBatchBytes,
          maxInFlight,
          writerFactory,
          DEFAULT_SLEEPER);
    }

    AsyncWriteFn(
        SpannerConfig spannerConfig,
        int maxBatchRows,
        int maxBatchMutations,
        long maxBatchBytes,
        int maxInFlight,
        BatchWriterFactory writerFactory,
        Sleeper sleeper) {
      this.spannerConfig = spannerConfig;
      this.maxBatchRows = maxBatchRows;
      this.maxBatchMutations = maxBatchMutations;
      this.maxBatchBytes = maxBatchBytes;
      this.maxInFlight = maxInFlight;
      this.writerFactory = writerFactory;
      this.sleeper = sleeper != null ? sleeper : DEFAULT_SLEEPER;
    }

    @Setup
    public void setup() {
      this.writer = writerFactory.create(spannerConfig);
      this.effectiveMaxInFlight = isEmulator(spannerConfig) ? 1 : maxInFlight;
      this.permits = new Semaphore(effectiveMaxInFlight);
      AtomicInteger threadIdx = new AtomicInteger(1);
      ThreadFactory tf =
          r -> {
            Thread t = new Thread(r, "async-spanner-write-" + threadIdx.getAndIncrement());
            t.setDaemon(true);
            return t;
          };
      this.executor = Executors.newFixedThreadPool(effectiveMaxInFlight, tf);
    }

    @StartBundle
    public void startBundle() {
      this.buffer = new ArrayList<>();
      this.bufferedGroups = 0;
      this.bufferedRows = 0;
      this.bufferedMutations = 0;
      this.bufferedBytes = 0L;
      this.inFlightFutures = new ArrayList<>();
      this.firstError = new AtomicReference<>(null);
      this.pendingSuccessBatches = new AtomicLong(0);
      this.pendingSuccessGroups = new AtomicLong(0);
      this.pendingFailureBatches = new AtomicLong(0);
      this.pendingLatenciesMs = new ConcurrentLinkedQueue<>();
    }

    @ProcessElement
    public void processElement(@Element MutationGroup group) {
      drainMetrics();
      checkAndThrowIfFailed();

      long groupRows = group.size();
      int groupMutations = estimateMutationCount(group);
      long groupBytes = estimateMutationGroupBytes(group);

      // Flush current buffer first if adding this atomic MutationGroup would exceed any limit.
      if (!buffer.isEmpty()
          && (bufferedRows + groupRows > maxBatchRows
              || bufferedMutations + groupMutations > maxBatchMutations
              || bufferedBytes + groupBytes > maxBatchBytes)) {
        flushBufferAsync();
      }

      // Append the entire MutationGroup atomically (never split parent + child mutations).
      buffer.add(group.primary());
      for (Mutation m : group.attached()) {
        buffer.add(m);
      }
      bufferedGroups++;
      bufferedRows += groupRows;
      bufferedMutations += groupMutations;
      bufferedBytes += groupBytes;

      // Immediately flush if this group filled or exceeded a batch limit on its own.
      if (bufferedRows >= maxBatchRows
          || bufferedMutations >= maxBatchMutations
          || bufferedBytes >= maxBatchBytes) {
        flushBufferAsync();
      }
    }

    @FinishBundle
    public void finishBundle() {
      try {
        if (firstError.get() == null) {
          flushBufferAsync();
        }
      } finally {
        awaitAllInFlight();
        drainMetrics();
        clearBundleState();
      }
      checkAndThrowIfFailed();
    }

    @Teardown
    public void teardown() {
      if (executor != null) {
        executor.shutdownNow();
        try {
          executor.awaitTermination(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        executor = null;
      }
      if (writer != null) {
        writer.close();
        writer = null;
      }
    }

    private void flushBufferAsync() {
      if (buffer == null || buffer.isEmpty()) {
        return;
      }
      final List<Mutation> batch = buffer;
      final int groupCount = bufferedGroups;
      this.buffer = new ArrayList<>();
      this.bufferedGroups = 0;
      this.bufferedRows = 0;
      this.bufferedMutations = 0;
      this.bufferedBytes = 0L;

      try {
        permits.acquire();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        firstError.compareAndSet(null, e);
        throw new RuntimeException("Interrupted waiting for async Spanner write permit", e);
      }

      // Re-check for async errors that may have occurred while waiting for a permit.
      drainMetrics();
      if (firstError.get() != null) {
        permits.release();
        checkAndThrowIfFailed();
      }

      final long startNanos = System.nanoTime();
      final AtomicReference<Throwable> bundleError = this.firstError;
      final AtomicLong bundleSuccessBatches = this.pendingSuccessBatches;
      final AtomicLong bundleSuccessGroups = this.pendingSuccessGroups;
      final AtomicLong bundleFailureBatches = this.pendingFailureBatches;
      final ConcurrentLinkedQueue<Long> bundleLatencies = this.pendingLatenciesMs;

      CompletableFuture<Void> future;
      try {
        future =
            CompletableFuture.runAsync(
                () -> {
                  try {
                    writeWithTransientRetry(batch);
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    bundleSuccessBatches.incrementAndGet();
                    bundleSuccessGroups.addAndGet(groupCount);
                    bundleLatencies.add(elapsedMs);
                  } catch (Throwable t) {
                    bundleFailureBatches.incrementAndGet();
                    bundleError.compareAndSet(null, t);
                    LOGGER.error(
                        "Async Spanner write failed for batch of {} mutations ({} groups)",
                        batch.size(),
                        groupCount,
                        t);
                  } finally {
                    permits.release();
                  }
                },
                executor);
      } catch (RuntimeException | Error submissionErr) {
        permits.release();
        bundleFailureBatches.incrementAndGet();
        bundleError.compareAndSet(null, submissionErr);
        throw submissionErr;
      }
      inFlightFutures.add(future);

      // Periodically prune completed futures so memory stays O(maxInFlight) on large bundles.
      if (inFlightFutures.size() >= effectiveMaxInFlight * 4) {
        inFlightFutures.removeIf(CompletableFuture::isDone);
      }
    }

    private static boolean isRetryableSpannerError(SpannerException e) {
      if (e.isRetryable()) {
        return true;
      }
      ErrorCode code = e.getErrorCode();
      return code == ErrorCode.ABORTED
          || code == ErrorCode.DEADLINE_EXCEEDED
          || code == ErrorCode.UNAVAILABLE
          || code == ErrorCode.RESOURCE_EXHAUSTED
          || code == ErrorCode.INTERNAL;
    }

    private void writeWithTransientRetry(List<Mutation> batch) {
      long backoffMs = INITIAL_RETRY_BACKOFF_MS;
      for (int attempt = 0; ; attempt++) {
        try {
          writer.writeBatch(batch);
          return;
        } catch (SpannerException e) {
          if (isRetryableSpannerError(e) && attempt < MAX_TRANSIENT_RETRIES) {
            long delayMs = e.getRetryDelayInMillis();
            long jitterMs = ThreadLocalRandom.current().nextLong(0, Math.max(1L, backoffMs / 2));
            long sleepMs = delayMs > 0 ? delayMs : backoffMs + jitterMs;
            backoffMs = Math.min(backoffMs * 2, MAX_RETRY_BACKOFF_MS);
            LOGGER.warn(
                "Transient Spanner {} on async batch of {} mutations (attempt {}/{}), backing off {}ms",
                e.getErrorCode(),
                batch.size(),
                attempt + 1,
                MAX_TRANSIENT_RETRIES,
                sleepMs);
            try {
              sleeper.sleep(sleepMs);
            } catch (InterruptedException ie) {
              Thread.currentThread().interrupt();
              throw e;
            }
            continue;
          }
          throw e;
        }
      }
    }

    private void awaitAllInFlight() {
      if (inFlightFutures == null) {
        return;
      }
      for (CompletableFuture<Void> f : inFlightFutures) {
        try {
          f.get();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          firstError.compareAndSet(null, e);
        } catch (ExecutionException e) {
          Throwable cause = e.getCause() != null ? e.getCause() : e;
          firstError.compareAndSet(null, cause);
        }
      }
      inFlightFutures.clear();
    }

    private void drainMetrics() {
      if (pendingSuccessBatches == null) {
        return;
      }
      long okBatches = pendingSuccessBatches.getAndSet(0);
      if (okBatches > 0) {
        spannerWriteSuccess.inc(okBatches);
      }
      long okGroups = pendingSuccessGroups.getAndSet(0);
      if (okGroups > 0) {
        mutationGroupsWriteSuccess.inc(okGroups);
      }
      long failBatches = pendingFailureBatches.getAndSet(0);
      if (failBatches > 0) {
        spannerWriteFailures.inc(failBatches);
      }
      Long latency;
      while ((latency = pendingLatenciesMs.poll()) != null) {
        spannerWriteLatencyMs.update(latency);
      }
    }

    private void clearBundleState() {
      this.buffer = null;
      this.bufferedGroups = 0;
      this.bufferedRows = 0;
      this.bufferedMutations = 0;
      this.bufferedBytes = 0L;
      this.inFlightFutures = null;
    }

    private void checkAndThrowIfFailed() {
      Throwable err = firstError != null ? firstError.get() : null;
      if (err != null) {
        if (err instanceof RuntimeException) {
          throw (RuntimeException) err;
        }
        throw new RuntimeException("Async Spanner write failed", err);
      }
    }
  }

  public static final class Builder {
    private SpannerConfig spannerConfig;
    private int maxBatchRows = DEFAULT_MAX_BATCH_ROWS;
    private int maxBatchMutations = DEFAULT_MAX_BATCH_MUTATIONS;
    private long maxBatchBytes = DEFAULT_MAX_BATCH_BYTES;
    private int maxInFlight = DEFAULT_MAX_IN_FLIGHT;
    private BatchWriterFactory writerFactory;

    private Builder() {}

    public Builder spannerConfig(SpannerConfig spannerConfig) {
      this.spannerConfig = spannerConfig;
      return this;
    }

    public Builder maxBatchRows(int maxBatchRows) {
      this.maxBatchRows = maxBatchRows;
      return this;
    }

    public Builder maxBatchMutations(int maxBatchMutations) {
      this.maxBatchMutations = maxBatchMutations;
      return this;
    }

    public Builder maxBatchBytes(long maxBatchBytes) {
      this.maxBatchBytes = maxBatchBytes;
      return this;
    }

    public Builder maxInFlight(int maxInFlight) {
      this.maxInFlight = maxInFlight;
      return this;
    }

    Builder writerFactory(BatchWriterFactory writerFactory) {
      this.writerFactory = writerFactory;
      return this;
    }

    public AsyncSpannerWrite build() {
      return new AsyncSpannerWrite(this);
    }
  }
}
