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

package org.datacommons.ingestion.pipeline;

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Options.UpdateOption;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.Statement;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.spanner.SpannerWriteResult;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.datacommons.ingestion.spanner.SpannerClient;

/**
 * Shared test helper extending {@link SpannerClient} that captures written {@link Mutation}s and
 * Partitioned DML delete {@link Statement}s in memory instead of hitting a live Spanner instance.
 */
public class MockSpannerClient extends SpannerClient {
  private static final List<Mutation> CAPTURED_MUTATIONS =
      Collections.synchronizedList(new ArrayList<>());
  private static final List<Statement> CAPTURED_DELETE_STATEMENTS =
      Collections.synchronizedList(new ArrayList<>());
  private static final List<List<UpdateOption>> CAPTURED_DELETE_OPTIONS =
      Collections.synchronizedList(new ArrayList<>());

  private final transient PCollection<Void> deleteSignal;
  private final transient SpannerWriteResult mockWriteResult;
  private final long deletedRowsReturned;

  public MockSpannerClient() {
    this(null, null, 0L);
  }

  public MockSpannerClient(long deletedRowsReturned) {
    this(null, null, deletedRowsReturned);
  }

  public MockSpannerClient(SpannerWriteResult mockWriteResult) {
    this(null, mockWriteResult, 0L);
  }

  public MockSpannerClient(PCollection<Void> deleteSignal, SpannerWriteResult mockWriteResult) {
    this(deleteSignal, mockWriteResult, 0L);
  }

  private MockSpannerClient(
      PCollection<Void> deleteSignal,
      SpannerWriteResult mockWriteResult,
      long deletedRowsReturned) {
    super(
        SpannerClient.builder()
            .gcpProjectId("test")
            .spannerInstanceId("test")
            .spannerDatabaseId("test"));
    this.deleteSignal = deleteSignal;
    this.mockWriteResult = mockWriteResult;
    this.deletedRowsReturned = deletedRowsReturned;
  }

  public static List<Mutation> getCapturedMutations() {
    return CAPTURED_MUTATIONS;
  }

  public static void clearCapturedMutations() {
    CAPTURED_MUTATIONS.clear();
  }

  public static List<Statement> getCapturedDeleteStatements() {
    return CAPTURED_DELETE_STATEMENTS;
  }

  public static List<List<UpdateOption>> getCapturedDeleteOptions() {
    return CAPTURED_DELETE_OPTIONS;
  }

  public static void clearCapturedDeletes() {
    CAPTURED_DELETE_STATEMENTS.clear();
    CAPTURED_DELETE_OPTIONS.clear();
  }

  @Override
  public PCollection<Void> deleteDataForImport(
      Pipeline pipeline, String importName, String tableName, String columnName) {
    if (deleteSignal != null) {
      return deleteSignal;
    }
    return super.deleteDataForImport(pipeline, importName, tableName, columnName);
  }

  @Override
  public Spanner createSpanner() {
    return (Spanner)
        Proxy.newProxyInstance(
            Spanner.class.getClassLoader(),
            new Class<?>[] {Spanner.class},
            (proxy, method, args) -> {
              if ("close".equals(method.getName())) {
                return null;
              }
              if (method.getDeclaringClass() == Object.class) {
                return handleObjectMethod(proxy, method, args);
              }
              throw new UnsupportedOperationException("Unexpected Spanner call: " + method);
            });
  }

  @Override
  public DatabaseClient getDatabaseClient(Spanner spanner) {
    return (DatabaseClient)
        Proxy.newProxyInstance(
            DatabaseClient.class.getClassLoader(),
            new Class<?>[] {DatabaseClient.class},
            (proxy, method, args) -> {
              if ("executePartitionedUpdate".equals(method.getName())) {
                Statement statement = (Statement) args[0];
                UpdateOption[] opts =
                    args.length > 1 && args[1] != null
                        ? (UpdateOption[]) args[1]
                        : new UpdateOption[0];
                CAPTURED_DELETE_STATEMENTS.add(statement);
                CAPTURED_DELETE_OPTIONS.add(Arrays.asList(opts));
                return deletedRowsReturned;
              }
              if (method.getDeclaringClass() == Object.class) {
                return handleObjectMethod(proxy, method, args);
              }
              throw new UnsupportedOperationException("Unexpected DatabaseClient call: " + method);
            });
  }

  @Override
  public SpannerWriteResult writeMutations(
      Pipeline pipeline, String name, PCollection<Mutation> mutations) {
    mutations.apply(
        "Capture" + name + "Mutations",
        ParDo.of(
            new DoFn<Mutation, Void>() {
              @ProcessElement
              public void processElement(@Element Mutation m) {
                CAPTURED_MUTATIONS.add(m);
              }
            }));
    return mockWriteResult;
  }

  private static Object handleObjectMethod(Object proxy, Method method, Object[] args) {
    return switch (method.getName()) {
      case "toString" -> proxy.getClass().getName();
      case "hashCode" -> System.identityHashCode(proxy);
      case "equals" -> proxy == args[0];
      default -> throw new UnsupportedOperationException("Unexpected Object method: " + method);
    };
  }
}
