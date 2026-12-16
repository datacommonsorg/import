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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.SpannerExceptionFactory;
import com.google.cloud.spanner.Value;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
import org.apache.beam.sdk.io.gcp.spanner.SpannerConfig;
import org.apache.beam.sdk.metrics.MetricNameFilter;
import org.apache.beam.sdk.metrics.MetricResult;
import org.apache.beam.sdk.metrics.MetricsFilter;
import org.apache.beam.sdk.options.ValueProvider;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.junit.Rule;
import org.junit.Test;

public class AsyncSpannerWriteTest {

  @Rule public final transient TestPipeline pipeline = TestPipeline.create();

  private static SpannerConfig testConfig() {
    return SpannerConfig.create()
        .withProjectId("test-project")
        .withInstanceId("test-instance")
        .withDatabaseId("test-db");
  }

  private static Mutation nodeMutation(String id, String payload) {
    return Mutation.newInsertOrUpdateBuilder("Node")
        .set("subject_id")
        .to(id)
        .set("value")
        .to(payload)
        .set("last_update_timestamp")
        .to(Value.COMMIT_TIMESTAMP)
        .build();
  }

  private static MutationGroup seriesGroup(String seriesId, int numObs) {
    Mutation ts =
        Mutation.newInsertOrUpdateBuilder("TimeSeries")
            .set("variable_measured")
            .to(seriesId)
            .build();
    List<Mutation> obs = new ArrayList<>(numObs);
    for (int i = 0; i < numObs; i++) {
      obs.add(
          Mutation.newInsertOrUpdateBuilder("Observation")
              .set("variable_measured")
              .to(seriesId)
              .set("date")
              .to(String.format("%04d", 2000 + i))
              .set("value")
              .to(String.valueOf(i))
              .build());
    }
    return obs.isEmpty() ? MutationGroup.create(ts) : MutationGroup.create(ts, obs);
  }

  @Test
  public void testBatchingThresholds_rowCountAndAtomicMutationGroup() {
    List<List<Mutation>> batches = new CopyOnWriteArrayList<>();
    AsyncSpannerWrite.AsyncWriteFn fn =
        new AsyncSpannerWrite.AsyncWriteFn(
            testConfig(),
            /* maxBatchRows= */ 5,
            /* maxBatchMutations= */ 1000,
            /* maxBatchBytes= */ 1024 * 1024,
            /* maxInFlight= */ 1,
            cfg ->
                new AsyncSpannerWrite.BatchWriter() {
                  @Override
                  public void writeBatch(List<Mutation> mutations) {
                    batches.add(new ArrayList<>(mutations));
                  }

                  @Override
                  public void close() {}
                });

    fn.setup();
    fn.startBundle();
    // Group 0: 1 TS + 2 Obs = 3 rows -> buffered (3 <= 5)
    fn.processElement(seriesGroup("s0", 2));
    // Group 1: 1 TS + 2 Obs = 3 rows -> 3 + 3 = 6 > 5 -> flushes Group 0, buffers Group 1
    fn.processElement(seriesGroup("s1", 2));
    // Group 2: oversized 1 TS + 6 Obs = 7 rows (> 5) -> flushes Group 1, sends Group 2 alone
    // atomically without splitting!
    fn.processElement(seriesGroup("s2", 6));
    // Group 3: 1 TS + 0 Obs = 1 row -> buffered
    fn.processElement(seriesGroup("s3", 0));
    fn.finishBundle();
    fn.teardown();

    assertEquals(4, batches.size());
    assertEquals(3, batches.get(0).size());
    assertEquals(3, batches.get(1).size());
    assertEquals(7, batches.get(2).size());
    assertEquals(1, batches.get(3).size());

    // Verify oversized Group 2 stayed completely intact in batch 2
    assertEquals("TimeSeries", batches.get(2).get(0).getTable());
    assertEquals("s2", batches.get(2).get(0).asMap().get("variable_measured").getString());
    for (int i = 1; i < 7; i++) {
      assertEquals("Observation", batches.get(2).get(i).getTable());
      assertEquals("s2", batches.get(2).get(i).asMap().get("variable_measured").getString());
    }
  }

  @Test
  public void testBatchingThresholds_byteSizeAndDeleteMutations() {
    List<List<Mutation>> batches = new CopyOnWriteArrayList<>();
    AsyncSpannerWrite.AsyncWriteFn fn =
        new AsyncSpannerWrite.AsyncWriteFn(
            testConfig(),
            /* maxBatchRows= */ 1000,
            /* maxBatchMutations= */ 10000,
            /* maxBatchBytes= */ 500,
            /* maxInFlight= */ 1,
            cfg ->
                new AsyncSpannerWrite.BatchWriter() {
                  @Override
                  public void writeBatch(List<Mutation> mutations) {
                    batches.add(new ArrayList<>(mutations));
                  }

                  @Override
                  public void close() {}
                });

    String payload200 = "x".repeat(200);
    fn.setup();
    fn.startBundle();
    // Each mutation is ~260 bytes: 1 fits (260 <= 500), 2nd pushes over 500 -> separate batches.
    fn.processElement(MutationGroup.create(nodeMutation("n0", payload200)));
    fn.processElement(MutationGroup.create(nodeMutation("n1", payload200)));
    // DELETE mutation must be handled cleanly without calling asMap().
    fn.processElement(
        MutationGroup.create(Mutation.delete("TimeSeries", Key.of("var1", "geo1", "", "f1"))));
    fn.finishBundle();
    fn.teardown();

    assertEquals(2, batches.size());
    assertEquals(1, batches.get(0).size());
    assertEquals(2, batches.get(1).size());
    assertEquals(Mutation.Op.DELETE, batches.get(1).get(1).getOperation());
  }

  @Test
  public void testBoundedConcurrency_neverExceedsMaxInFlight() {
    final int maxInFlight = 3;
    final AtomicInteger currentInFlight = new AtomicInteger(0);
    final AtomicInteger peakInFlight = new AtomicInteger(0);
    final AtomicInteger totalBatches = new AtomicInteger(0);

    AsyncSpannerWrite.AsyncWriteFn fn =
        new AsyncSpannerWrite.AsyncWriteFn(
            testConfig(),
            /* maxBatchRows= */ 1,
            /* maxBatchMutations= */ 1000,
            /* maxBatchBytes= */ 1024 * 1024,
            maxInFlight,
            cfg ->
                new AsyncSpannerWrite.BatchWriter() {
                  @Override
                  public void writeBatch(List<Mutation> mutations) {
                    int active = currentInFlight.incrementAndGet();
                    peakInFlight.accumulateAndGet(active, Math::max);
                    try {
                      Thread.sleep(25);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    } finally {
                      currentInFlight.decrementAndGet();
                      totalBatches.incrementAndGet();
                    }
                  }

                  @Override
                  public void close() {}
                });

    fn.setup();
    fn.startBundle();
    for (int i = 0; i < 15; i++) {
      fn.processElement(MutationGroup.create(nodeMutation("k" + i, "v")));
    }
    fn.finishBundle();
    fn.teardown();

    assertEquals(15, totalBatches.get());
    assertEquals(0, currentInFlight.get());
    assertTrue(
        "Expected concurrent commits (>= 2), observed peak=" + peakInFlight.get(),
        peakInFlight.get() >= 2);
    assertTrue(
        "Peak in-flight commits ("
            + peakInFlight.get()
            + ") exceeded maxInFlight ("
            + maxInFlight
            + ")",
        peakInFlight.get() <= maxInFlight);
  }

  @Test
  public void testFinishBundle_drainsAllInFlightFuturesBeforeReturning() throws Exception {
    final CountDownLatch allowComplete = new CountDownLatch(1);
    final AtomicInteger completed = new AtomicInteger(0);
    final CountDownLatch started = new CountDownLatch(4);

    AsyncSpannerWrite.AsyncWriteFn fn =
        new AsyncSpannerWrite.AsyncWriteFn(
            testConfig(),
            /* maxBatchRows= */ 1,
            /* maxBatchMutations= */ 1000,
            /* maxBatchBytes= */ 1024 * 1024,
            /* maxInFlight= */ 4,
            cfg ->
                new AsyncSpannerWrite.BatchWriter() {
                  @Override
                  public void writeBatch(List<Mutation> mutations) {
                    started.countDown();
                    try {
                      allowComplete.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                    completed.incrementAndGet();
                  }

                  @Override
                  public void close() {}
                });

    fn.setup();
    fn.startBundle();
    for (int i = 0; i < 4; i++) {
      fn.processElement(MutationGroup.create(nodeMutation("k" + i, "v")));
    }
    assertTrue("All 4 async writes should start in parallel", started.await(5, TimeUnit.SECONDS));
    assertEquals("None should have completed before latch release", 0, completed.get());

    // Release the latch from a background thread after finishBundle() is waiting.
    Thread releaser =
        new Thread(
            () -> {
              try {
                Thread.sleep(40);
              } catch (InterruptedException ignored) {
              }
              allowComplete.countDown();
            });
    releaser.start();

    fn.finishBundle();
    releaser.join(5000);
    fn.teardown();

    assertEquals("finishBundle() must drain all 4 in-flight commits", 4, completed.get());
  }

  @Test
  public void testAsyncFailurePropagation_failsBundleRatherThanSilentDrop() {
    final AtomicInteger callCount = new AtomicInteger(0);
    AsyncSpannerWrite.AsyncWriteFn fn =
        new AsyncSpannerWrite.AsyncWriteFn(
            testConfig(),
            /* maxBatchRows= */ 1,
            /* maxBatchMutations= */ 1000,
            /* maxBatchBytes= */ 1024 * 1024,
            /* maxInFlight= */ 4,
            cfg ->
                new AsyncSpannerWrite.BatchWriter() {
                  @Override
                  public void writeBatch(List<Mutation> mutations) {
                    if (callCount.incrementAndGet() == 2) {
                      throw new IllegalStateException("simulated Spanner commit failure");
                    }
                  }

                  @Override
                  public void close() {}
                });

    fn.setup();
    fn.startBundle();
    try {
      for (int i = 0; i < 4; i++) {
        fn.processElement(MutationGroup.create(nodeMutation("k" + i, "v")));
      }
      fn.finishBundle();
      fail("Expected async Spanner write failure to propagate out of bundle");
    } catch (IllegalStateException expected) {
      assertTrue(expected.getMessage().contains("simulated Spanner commit failure"));
    } finally {
      fn.teardown();
    }
  }

  @Test
  public void testAbortedError_retriedAndSucceeds() {
    final AtomicInteger attempts = new AtomicInteger(0);
    AsyncSpannerWrite.AsyncWriteFn fn =
        new AsyncSpannerWrite.AsyncWriteFn(
            testConfig(),
            /* maxBatchRows= */ 10,
            /* maxBatchMutations= */ 1000,
            /* maxBatchBytes= */ 1024 * 1024,
            /* maxInFlight= */ 2,
            cfg ->
                new AsyncSpannerWrite.BatchWriter() {
                  @Override
                  public void writeBatch(List<Mutation> mutations) {
                    if (attempts.incrementAndGet() == 1) {
                      throw SpannerExceptionFactory.newSpannerException(
                          ErrorCode.ABORTED, "transient split move");
                    }
                  }

                  @Override
                  public void close() {}
                });

    fn.setup();
    fn.startBundle();
    fn.processElement(MutationGroup.create(nodeMutation("k0", "v")));
    fn.finishBundle();
    fn.teardown();

    assertEquals(2, attempts.get());
  }

  @Test
  public void testDefaults_maxInFlightIsTwo() {
    assertEquals(2, AsyncSpannerWrite.DEFAULT_MAX_IN_FLIGHT);
    AsyncSpannerWrite transform = AsyncSpannerWrite.builder().spannerConfig(testConfig()).build();
    assertEquals(2, transform.getMaxInFlight());
    assertEquals(AsyncSpannerWrite.DEFAULT_MAX_BATCH_ROWS, transform.getMaxBatchRows());
    assertEquals(AsyncSpannerWrite.DEFAULT_MAX_BATCH_MUTATIONS, transform.getMaxBatchMutations());
    assertEquals(AsyncSpannerWrite.DEFAULT_MAX_BATCH_BYTES, transform.getMaxBatchBytes());
  }

  @Test
  public void testEmulatorHost_clampsMaxInFlightToOne() {
    final AtomicInteger currentInFlight = new AtomicInteger(0);
    final AtomicInteger peakInFlight = new AtomicInteger(0);
    SpannerConfig emulatorConfig =
        testConfig().withEmulatorHost(ValueProvider.StaticValueProvider.of("localhost:9010"));

    AsyncSpannerWrite.AsyncWriteFn fn =
        new AsyncSpannerWrite.AsyncWriteFn(
            emulatorConfig,
            /* maxBatchRows= */ 1,
            /* maxBatchMutations= */ 1000,
            /* maxBatchBytes= */ 1024 * 1024,
            /* maxInFlight= */ 4,
            cfg ->
                new AsyncSpannerWrite.BatchWriter() {
                  @Override
                  public void writeBatch(List<Mutation> mutations) {
                    int active = currentInFlight.incrementAndGet();
                    peakInFlight.accumulateAndGet(active, Math::max);
                    try {
                      Thread.sleep(10);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    } finally {
                      currentInFlight.decrementAndGet();
                    }
                  }

                  @Override
                  public void close() {}
                });

    fn.setup();
    fn.startBundle();
    for (int i = 0; i < 6; i++) {
      fn.processElement(MutationGroup.create(nodeMutation("emu-" + i, "v")));
    }
    fn.finishBundle();
    fn.teardown();

    assertEquals(1, peakInFlight.get());
  }

  @Test
  public void testTransientRetryableErrors_retriedWithExponentialBackoff() {
    ErrorCode[] transientCodes = {
      ErrorCode.DEADLINE_EXCEEDED,
      ErrorCode.UNAVAILABLE,
      ErrorCode.RESOURCE_EXHAUSTED,
      ErrorCode.INTERNAL
    };

    for (ErrorCode code : transientCodes) {
      final AtomicInteger attempts = new AtomicInteger(0);
      final List<Long> sleepDurations = new CopyOnWriteArrayList<>();

      AsyncSpannerWrite.AsyncWriteFn fn =
          new AsyncSpannerWrite.AsyncWriteFn(
              testConfig(),
              /* maxBatchRows= */ 10,
              /* maxBatchMutations= */ 1000,
              /* maxBatchBytes= */ 1024 * 1024,
              /* maxInFlight= */ 2,
              cfg ->
                  new AsyncSpannerWrite.BatchWriter() {
                    @Override
                    public void writeBatch(List<Mutation> mutations) {
                      int attempt = attempts.incrementAndGet();
                      if (attempt <= 3) {
                        throw SpannerExceptionFactory.newSpannerException(
                            code, "simulated transient " + code);
                      }
                    }

                    @Override
                    public void close() {}
                  },
              sleepDurations::add);

      fn.setup();
      fn.startBundle();
      fn.processElement(MutationGroup.create(nodeMutation("k-" + code.name(), "v")));
      fn.finishBundle();
      fn.teardown();

      assertEquals("Expected 3 retries + 1 success for " + code, 4, attempts.get());
      assertEquals(3, sleepDurations.size());
      // Exponential backoff + jitter: [100,150), [200,300), [400,600)
      assertTrue(
          "1st backoff out of [100,150): " + sleepDurations.get(0),
          sleepDurations.get(0) >= 100L && sleepDurations.get(0) < 150L);
      assertTrue(
          "2nd backoff out of [200,300): " + sleepDurations.get(1),
          sleepDurations.get(1) >= 200L && sleepDurations.get(1) < 300L);
      assertTrue(
          "3rd backoff out of [400,600): " + sleepDurations.get(2),
          sleepDurations.get(2) >= 400L && sleepDurations.get(2) < 600L);
    }
  }

  @Test
  public void testRetryExhaustion_failsBundleAfterMaxTransientRetries() {
    final AtomicInteger attempts = new AtomicInteger(0);
    final List<Long> sleepDurations = new CopyOnWriteArrayList<>();

    AsyncSpannerWrite.AsyncWriteFn fn =
        new AsyncSpannerWrite.AsyncWriteFn(
            testConfig(),
            /* maxBatchRows= */ 10,
            /* maxBatchMutations= */ 1000,
            /* maxBatchBytes= */ 1024 * 1024,
            /* maxInFlight= */ 2,
            cfg ->
                new AsyncSpannerWrite.BatchWriter() {
                  @Override
                  public void writeBatch(List<Mutation> mutations) {
                    attempts.incrementAndGet();
                    throw SpannerExceptionFactory.newSpannerException(
                        ErrorCode.DEADLINE_EXCEEDED, "persistent deadline exceeded");
                  }

                  @Override
                  public void close() {}
                },
            sleepDurations::add);

    fn.setup();
    fn.startBundle();
    try {
      // Buffered (1 < maxBatchRows=10) so flush is triggered inside finishBundle().
      fn.processElement(MutationGroup.create(nodeMutation("exhaust-0", "v")));
      fn.finishBundle();
      fail("Expected SpannerException after retry exhaustion to propagate out of finishBundle");
    } catch (SpannerException expected) {
      assertEquals(ErrorCode.DEADLINE_EXCEEDED, expected.getErrorCode());
    } finally {
      fn.teardown();
    }

    // 1 initial attempt + 10 retries = 11 total attempts, 10 backoff sleeps capped at < 15_000ms
    assertEquals(11, attempts.get());
    assertEquals(10, sleepDurations.size());
    assertTrue(
        "Max backoff with jitter should be capped below 15000ms, got " + sleepDurations.get(9),
        sleepDurations.get(9) >= 10_000L && sleepDurations.get(9) < 15_000L);
  }

  @Test
  public void testNonRetryableSpannerException_failsImmediatelyWithoutRetry() {
    final AtomicInteger attempts = new AtomicInteger(0);
    final List<Long> sleepDurations = new CopyOnWriteArrayList<>();

    AsyncSpannerWrite.AsyncWriteFn fn =
        new AsyncSpannerWrite.AsyncWriteFn(
            testConfig(),
            /* maxBatchRows= */ 10,
            /* maxBatchMutations= */ 1000,
            /* maxBatchBytes= */ 1024 * 1024,
            /* maxInFlight= */ 2,
            cfg ->
                new AsyncSpannerWrite.BatchWriter() {
                  @Override
                  public void writeBatch(List<Mutation> mutations) {
                    attempts.incrementAndGet();
                    throw SpannerExceptionFactory.newSpannerException(
                        ErrorCode.INVALID_ARGUMENT, "invalid mutation column");
                  }

                  @Override
                  public void close() {}
                },
            sleepDurations::add);

    fn.setup();
    fn.startBundle();
    try {
      fn.processElement(MutationGroup.create(nodeMutation("bad-arg", "v")));
      fn.finishBundle();
      fail("Expected non-retryable INVALID_ARGUMENT to propagate out of finishBundle");
    } catch (SpannerException expected) {
      assertEquals(ErrorCode.INVALID_ARGUMENT, expected.getErrorCode());
    } finally {
      fn.teardown();
    }

    assertEquals(1, attempts.get());
    assertTrue("Non-retryable error must not sleep/retry", sleepDurations.isEmpty());
  }

  @Test
  public void testExactPkOrderPreservedAcrossBatches() {
    List<List<Mutation>> batches = new CopyOnWriteArrayList<>();
    AsyncSpannerWrite.AsyncWriteFn fn =
        new AsyncSpannerWrite.AsyncWriteFn(
            testConfig(),
            /* maxBatchRows= */ 7,
            /* maxBatchMutations= */ 10000,
            /* maxBatchBytes= */ 1024 * 1024,
            /* maxInFlight= */ 4,
            cfg ->
                new AsyncSpannerWrite.BatchWriter() {
                  @Override
                  public void writeBatch(List<Mutation> mutations) {
                    batches.add(new ArrayList<>(mutations));
                  }

                  @Override
                  public void close() {}
                });

    fn.setup();
    fn.startBundle();
    int total = 50;
    for (int i = 0; i < total; i++) {
      fn.processElement(MutationGroup.create(nodeMutation(String.format("key-%04d", i), "v")));
    }
    fn.finishBundle();
    fn.teardown();

    // Every batch must be strictly sorted in PK order and contiguous.
    List<List<Mutation>> sortedBatches = new ArrayList<>(batches);
    sortedBatches.sort(
        Comparator.comparing(b -> b.get(0).asMap().get("subject_id").getString()));

    List<String> reconstructed = new ArrayList<>();
    for (List<Mutation> batch : sortedBatches) {
      String prev = null;
      for (Mutation m : batch) {
        String id = m.asMap().get("subject_id").getString();
        if (prev != null) {
          assertTrue("Batch must preserve strict PK order", prev.compareTo(id) < 0);
        }
        prev = id;
        reconstructed.add(id);
      }
    }

    assertEquals(total, reconstructed.size());
    for (int i = 0; i < total; i++) {
      assertEquals(String.format("key-%04d", i), reconstructed.get(i));
    }
  }

  // Static collector for Beam TestPipeline serialization across DoFn instances.
  private static final List<List<Mutation>> PIPELINE_BATCHES =
      Collections.synchronizedList(new ArrayList<>());

  private static final class RecordingWriterFactory
      implements AsyncSpannerWrite.BatchWriterFactory {
    @Override
    public AsyncSpannerWrite.BatchWriter create(SpannerConfig cfg) {
      return new AsyncSpannerWrite.BatchWriter() {
        @Override
        public void writeBatch(List<Mutation> mutations) {
          PIPELINE_BATCHES.add(new ArrayList<>(mutations));
        }

        @Override
        public void close() {}
      };
    }
  }

  @Test
  public void testPipelineTransform_emitsMetricsAndWritesAllGroups() {
    PIPELINE_BATCHES.clear();
    List<MutationGroup> groups = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      groups.add(MutationGroup.create(nodeMutation(String.format("p-%02d", i), "val")));
    }

    AsyncSpannerWrite transform =
        AsyncSpannerWrite.builder()
            .spannerConfig(testConfig())
            .maxBatchRows(4)
            .maxBatchMutations(1000)
            .maxBatchBytes(1024 * 1024)
            .maxInFlight(4)
            .writerFactory(new RecordingWriterFactory())
            .build();

    pipeline.apply(Create.of(groups)).apply("TestAsyncWrite", transform);
    PipelineResult result = pipeline.run();
    result.waitUntilFinish();

    int totalWritten = PIPELINE_BATCHES.stream().mapToInt(List::size).sum();
    assertEquals(10, totalWritten);

    long writtenGroupsMetric = 0;
    for (MetricResult<Long> m :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(
                        MetricNameFilter.named(
                            AsyncSpannerWrite.class, "mutation_groups_write_success"))
                    .build())
            .getCounters()) {
      writtenGroupsMetric += m.getCommitted();
    }
    assertEquals(10L, writtenGroupsMetric);

    long successBatchesMetric = 0;
    for (MetricResult<Long> m :
        result
            .metrics()
            .queryMetrics(
                MetricsFilter.builder()
                    .addNameFilter(
                        MetricNameFilter.named(AsyncSpannerWrite.class, "spanner_write_success"))
                    .build())
            .getCounters()) {
      successBatchesMetric += m.getCommitted();
    }
    assertEquals(PIPELINE_BATCHES.size(), successBatchesMetric);
  }
}
