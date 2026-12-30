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

import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.ApiCallContext;
import com.google.api.gax.rpc.ServerStreamingCallSettings;
import com.google.api.gax.rpc.StatusCode;
import com.google.api.gax.rpc.UnaryCallSettings;
import com.google.auth.Credentials;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.DecodeMode;
import com.google.cloud.spanner.SessionPoolOptions;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.v1.stub.SpannerStubSettings;
import com.google.spanner.v1.SpannerGrpc;
import io.grpc.Context;
import io.grpc.MethodDescriptor;
import java.io.Serializable;
import java.time.Duration;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Configures process-shared {@link Spanner} clients with the 3-layer 6-hour timeout ({@code
 * watchdogTimeoutSeconds}, {@link SpannerStubSettings}, and {@link
 * SpannerOptions.CallContextConfigurator}), Data Boost {@code RESOURCE_EXHAUSTED} retries, {@link
 * DecodeMode#DIRECT}, and disabled built-in metrics.
 */
public final class SpannerClientFactory {

  private static final Logger LOG = LoggerFactory.getLogger(SpannerClientFactory.class);

  public static final String WATCHDOG_TIMEOUT_PROPERTY =
      "com.google.cloud.spanner.watchdogTimeoutSeconds";
  public static final String BATCH_HOST = "https://batch-spanner.googleapis.com/";
  public static final Duration STREAM_TIMEOUT = Duration.ofHours(6);
  public static final Duration PARTITION_RPC_TIMEOUT = Duration.ofMinutes(5);
  public static final int DEFAULT_MAX_ATTEMPTS = 100;

  private static final Object POOL_LOCK = new Object();
  private static final Map<String, RefCountedSpanner> SHARED_CLIENTS = new HashMap<>();

  private SpannerClientFactory() {}

  /** Serializable Spanner database coordinates shared across pipeline {@code DoFn}s. */
  public record SpannerTarget(String projectId, String instanceId, String databaseId)
      implements Serializable {
    private static final long serialVersionUID = 1L;

    public DatabaseId toDatabaseId() {
      return DatabaseId.of(projectId, instanceId, databaseId);
    }
  }

  private static final class RefCountedSpanner {
    final Spanner spanner;
    int refCount = 1;

    RefCountedSpanner(Spanner spanner) {
      this.spanner = spanner;
    }
  }

  /** Reference-counted handle to a process-wide shared {@link Spanner} client per worker JVM. */
  public static final class SharedSpannerHandle implements AutoCloseable {
    private final String projectId;
    private final Spanner spanner;
    private boolean released;

    private SharedSpannerHandle(String projectId, Spanner spanner) {
      this.projectId = projectId;
      this.spanner = spanner;
    }

    public Spanner spanner() {
      return spanner;
    }

    @Override
    public void close() {
      Spanner toClose = null;
      synchronized (POOL_LOCK) {
        if (released) {
          return;
        }
        released = true;
        RefCountedSpanner entry = SHARED_CLIENTS.get(projectId);
        if (entry != null && --entry.refCount <= 0) {
          SHARED_CLIENTS.remove(projectId);
          toClose = entry.spanner;
        }
      }
      // Close outside POOL_LOCK so blocking gRPC shutdown never stalls other threads.
      if (toClose != null) {
        try {
          toClose.close();
        } catch (RuntimeException e) {
          LOG.warn("Error closing shared Spanner client for project {}", projectId, e);
        }
      }
    }
  }

  public static SharedSpannerHandle acquireShared(SpannerTarget target) {
    return acquireShared(target, () -> buildSpannerOptions(target.projectId(), null).getService());
  }

  static SharedSpannerHandle acquireShared(SpannerTarget target, Supplier<Spanner> factory) {
    String key = target.projectId();
    synchronized (POOL_LOCK) {
      RefCountedSpanner entry = SHARED_CLIENTS.get(key);
      if (entry == null) {
        entry = new RefCountedSpanner(factory.get());
        SHARED_CLIENTS.put(key, entry);
      } else {
        entry.refCount++;
      }
      return new SharedSpannerHandle(key, entry.spanner);
    }
  }

  public static SpannerOptions buildSpannerOptions(String projectId, Credentials credentials) {
    // Layer 1: set watchdog property BEFORE SpannerOptions.newBuilder().
    System.setProperty(WATCHDOG_TIMEOUT_PROPERTY, String.valueOf(STREAM_TIMEOUT.getSeconds()));

    SpannerOptions.Builder builder =
        SpannerOptions.newBuilder()
            .setProjectId(projectId)
            .setHost(BATCH_HOST)
            .disableGrpcGcpExtension()
            .setBuiltInMetricsEnabled(false)
            .setDecodeMode(DecodeMode.DIRECT)
            .setSessionPoolOption(
                SessionPoolOptions.newBuilder().setMinSessions(0).setMaxSessions(8).build());
    if (credentials != null) {
      builder.setCredentials(credentials);
    }

    // Layer 2: SpannerStubSettings timeouts + RESOURCE_EXHAUSTED retries for Data Boost.
    SpannerStubSettings.Builder stub = builder.getSpannerStubSettingsBuilder();
    RetrySettings streamRetry =
        RetrySettings.newBuilder()
            .setInitialRpcTimeoutDuration(STREAM_TIMEOUT)
            .setMaxRpcTimeoutDuration(STREAM_TIMEOUT)
            .setTotalTimeoutDuration(STREAM_TIMEOUT)
            .setRpcTimeoutMultiplier(1.0)
            .setInitialRetryDelayDuration(Duration.ofSeconds(1))
            .setRetryDelayMultiplier(1.5)
            .setMaxRetryDelayDuration(Duration.ofSeconds(32))
            .setMaxAttempts(DEFAULT_MAX_ATTEMPTS)
            .build();
    configureStreaming(stub.streamingReadSettings(), streamRetry, STREAM_TIMEOUT);
    configureStreaming(stub.executeStreamingSqlSettings(), streamRetry, STREAM_TIMEOUT);

    RetrySettings partitionRetry =
        RetrySettings.newBuilder()
            .setInitialRpcTimeoutDuration(PARTITION_RPC_TIMEOUT)
            .setMaxRpcTimeoutDuration(PARTITION_RPC_TIMEOUT)
            .setTotalTimeoutDuration(PARTITION_RPC_TIMEOUT)
            .setRpcTimeoutMultiplier(1.0)
            .setInitialRetryDelayDuration(Duration.ofSeconds(1))
            .setRetryDelayMultiplier(1.5)
            .setMaxRetryDelayDuration(Duration.ofSeconds(16))
            .setMaxAttempts(20)
            .build();
    configureUnary(stub.partitionReadSettings(), partitionRetry);
    configureUnary(stub.partitionQuerySettings(), partitionRetry);
    return builder.build();
  }

  /**
   * Layer 3: Explicit {@link SpannerOptions.CallContextConfigurator} covering {@code Read}, {@code
   * StreamingRead}, {@code ExecuteStreamingSql}, {@code PartitionRead}, and {@code PartitionQuery}.
   */
  public static SpannerOptions.CallContextConfigurator createTimeoutConfigurator() {
    return new SpannerOptions.CallContextConfigurator() {
      @Override
      public <ReqT, RespT> ApiCallContext configure(
          ApiCallContext context, ReqT request, MethodDescriptor<ReqT, RespT> method) {
        ApiCallContext base = context != null ? context : GrpcCallContext.createDefault();
        if (SpannerGrpc.getStreamingReadMethod().equals(method)
            || SpannerGrpc.getReadMethod().equals(method)
            || SpannerGrpc.getExecuteStreamingSqlMethod().equals(method)) {
          return base.withTimeoutDuration(STREAM_TIMEOUT)
              .withStreamWaitTimeoutDuration(STREAM_TIMEOUT)
              .withStreamIdleTimeoutDuration(STREAM_TIMEOUT);
        }
        if (SpannerGrpc.getPartitionReadMethod().equals(method)
            || SpannerGrpc.getPartitionQueryMethod().equals(method)) {
          return base.withTimeoutDuration(PARTITION_RPC_TIMEOUT);
        }
        return null;
      }
    };
  }

  /** Layer 3: gRPC Context carrying per-call read/query/partition timeout overrides. */
  public static Context createTimeoutContext() {
    return Context.current()
        .withValue(SpannerOptions.CALL_CONTEXT_CONFIGURATOR_KEY, createTimeoutConfigurator());
  }

  private static <ReqT, RespT> void configureStreaming(
      ServerStreamingCallSettings.Builder<ReqT, RespT> b, RetrySettings retry, Duration timeout) {
    b.setRetrySettings(retry)
        .setIdleTimeoutDuration(timeout)
        .setWaitTimeoutDuration(timeout)
        .setRetryableCodes(withRetryableCodes(b.getRetryableCodes()));
  }

  private static <ReqT, RespT> void configureUnary(
      UnaryCallSettings.Builder<ReqT, RespT> b, RetrySettings retry) {
    b.setRetrySettings(retry).setRetryableCodes(withRetryableCodes(b.getRetryableCodes()));
  }

  private static Set<StatusCode.Code> withRetryableCodes(Set<StatusCode.Code> existing) {
    EnumSet<StatusCode.Code> codes =
        (existing == null || existing.isEmpty())
            ? EnumSet.noneOf(StatusCode.Code.class)
            : EnumSet.copyOf(existing);
    codes.add(StatusCode.Code.UNAVAILABLE);
    codes.add(StatusCode.Code.INTERNAL);
    codes.add(StatusCode.Code.DEADLINE_EXCEEDED);
    codes.add(StatusCode.Code.RESOURCE_EXHAUSTED);
    return codes;
  }
}
