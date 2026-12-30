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

package org.datacommons.export;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.rpc.ApiCallContext;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.NoCredentials;
import com.google.cloud.spanner.DecodeMode;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.v1.stub.SpannerStubSettings;
import com.google.spanner.v1.SpannerGrpc;
import io.grpc.Context;
import io.grpc.MethodDescriptor;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.datacommons.export.SpannerClientFactory.SharedSpannerHandle;
import org.datacommons.export.SpannerClientFactory.SpannerTarget;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for 3-layer 6h timeout, Data Boost retries, shared pool, and disabled metrics. */
@RunWith(JUnit4.class)
public class SpannerClientFactoryTest {

  private String previousWatchdogProperty;

  @Before
  public void saveWatchdogProperty() {
    previousWatchdogProperty = System.getProperty(SpannerClientFactory.WATCHDOG_TIMEOUT_PROPERTY);
  }

  @After
  public void restoreWatchdogProperty() {
    if (previousWatchdogProperty == null) {
      System.clearProperty(SpannerClientFactory.WATCHDOG_TIMEOUT_PROPERTY);
    } else {
      System.setProperty(SpannerClientFactory.WATCHDOG_TIMEOUT_PROPERTY, previousWatchdogProperty);
    }
  }

  @Test
  public void buildSpannerOptions_configuresThreeLayerTimeoutBatchHostAndDisabledMetrics() {
    SpannerOptions options =
        SpannerClientFactory.buildSpannerOptions("test-project", NoCredentials.getInstance());

    assertEquals("21600", System.getProperty(SpannerClientFactory.WATCHDOG_TIMEOUT_PROPERTY));
    assertEquals(SpannerClientFactory.BATCH_HOST, options.getHost());
    assertEquals(DecodeMode.DIRECT, options.getDecodeMode());
    assertFalse(
        "Built-in metrics must be disabled for read-only SAs", options.isEnableBuiltInMetrics());

    SpannerStubSettings stub = options.getSpannerStubSettings();
    Duration expectedTimeout = Duration.ofHours(6);

    assertEquals(
        expectedTimeout, stub.streamingReadSettings().getRetrySettings().getTotalTimeoutDuration());
    assertEquals(
        SpannerClientFactory.DEFAULT_MAX_ATTEMPTS,
        stub.streamingReadSettings().getRetrySettings().getMaxAttempts());
    assertTrue(
        stub.streamingReadSettings()
            .getRetryableCodes()
            .contains(StatusCode.Code.RESOURCE_EXHAUSTED));

    assertEquals(
        expectedTimeout,
        stub.executeStreamingSqlSettings().getRetrySettings().getTotalTimeoutDuration());
    assertEquals(
        SpannerClientFactory.DEFAULT_MAX_ATTEMPTS,
        stub.executeStreamingSqlSettings().getRetrySettings().getMaxAttempts());
    assertTrue(
        stub.executeStreamingSqlSettings()
            .getRetryableCodes()
            .contains(StatusCode.Code.RESOURCE_EXHAUSTED));
    assertTrue(
        stub.partitionReadSettings()
            .getRetryableCodes()
            .contains(StatusCode.Code.RESOURCE_EXHAUSTED));
    assertTrue(
        stub.partitionQuerySettings()
            .getRetryableCodes()
            .contains(StatusCode.Code.RESOURCE_EXHAUSTED));
  }

  @Test
  public void timeoutConfigurator_appliesStreamAndPartitionTimeoutsToAllFiveReadQueryMethods() {
    Context ctx = SpannerClientFactory.createTimeoutContext();
    SpannerOptions.CallContextConfigurator configurator =
        SpannerOptions.CALL_CONTEXT_CONFIGURATOR_KEY.get(ctx);
    assertNotNull(configurator);

    Duration sixHours = Duration.ofHours(6);
    for (MethodDescriptor<?, ?> method :
        new MethodDescriptor<?, ?>[] {
          SpannerGrpc.getReadMethod(),
          SpannerGrpc.getStreamingReadMethod(),
          SpannerGrpc.getExecuteStreamingSqlMethod()
        }) {
      ApiCallContext configured =
          configurator.configure(GrpcCallContext.createDefault(), null, method);
      assertNotNull("Expected override for " + method.getFullMethodName(), configured);
      assertEquals(sixHours, configured.getTimeoutDuration());
      assertEquals(sixHours, configured.getStreamWaitTimeoutDuration());
      assertEquals(sixHours, configured.getStreamIdleTimeoutDuration());
    }

    for (MethodDescriptor<?, ?> method :
        new MethodDescriptor<?, ?>[] {
          SpannerGrpc.getPartitionReadMethod(), SpannerGrpc.getPartitionQueryMethod()
        }) {
      ApiCallContext configured = configurator.configure(null, null, method);
      assertNotNull("Expected override for " + method.getFullMethodName(), configured);
      assertEquals(SpannerClientFactory.PARTITION_RPC_TIMEOUT, configured.getTimeoutDuration());
    }

    assertNull(
        "Unrelated RPCs should keep default context",
        configurator.configure(
            GrpcCallContext.createDefault(), null, SpannerGrpc.getCommitMethod()));
  }

  @Test
  public void acquireShared_reusesClientAcrossHandlesAndClosesOnceOnLastRelease() {
    SpannerTarget target = new SpannerTarget("shared-proj", "inst", "db");
    Spanner spanner1 = mock(Spanner.class);
    Spanner spanner2 = mock(Spanner.class);
    AtomicInteger creations = new AtomicInteger();

    SharedSpannerHandle h1 =
        SpannerClientFactory.acquireShared(
            target, () -> creations.incrementAndGet() == 1 ? spanner1 : spanner2);
    SharedSpannerHandle h2 =
        SpannerClientFactory.acquireShared(
            target, () -> creations.incrementAndGet() == 1 ? spanner1 : spanner2);

    assertSame(spanner1, h1.spanner());
    assertSame(spanner1, h2.spanner());
    assertEquals(1, creations.get());

    // Closing h1 twice is idempotent and must not decrement h2's refcount.
    h1.close();
    h1.close();
    verify(spanner1, never()).close();

    // Closing the last live handle closes the underlying Spanner client once.
    h2.close();
    verify(spanner1, times(1)).close();

    // Next acquire allocates a fresh client cleanly.
    try (SharedSpannerHandle h3 =
        SpannerClientFactory.acquireShared(
            target, () -> creations.incrementAndGet() == 1 ? spanner1 : spanner2)) {
      assertSame(spanner2, h3.spanner());
      assertEquals(2, creations.get());
    }
    verify(spanner2, times(1)).close();
  }
}
