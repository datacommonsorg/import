package org.datacommons.util;

import static com.google.common.collect.Lists.partition;
import static java.net.http.HttpClient.Version.HTTP_1_1;
import static java.util.stream.Collectors.toList;
import static org.datacommons.util.StringUtil.msgToJson;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Resolve.ResolveRequest;
import org.datacommons.proto.Resolve.ResolveResponse;

/**
 * Client to the DC resolution APIs.
 *
 * <p>If the number of nodes to resolve exceeds {@code chunkSize}, requests are partitioned into
 * batches of at most {@code chunkSize} and executed with bounded concurrency, request timeouts,
 * HTTP status checks, and exponential-backoff retries on transient errors.
 */
public class ReconClient {
  private static final Logger logger = LogManager.getLogger(ReconClient.class);

  static final String NUM_API_CALLS_COUNTER = "ReconClient_NumApiCalls";
  static final String FAILED_API_CALL_COUNTER = "ReconClient_FailedApiCall";
  static final String INVALID_RESPONSE_COUNTER = "ReconClient_InvalidResponse";

  private static final int DEFAULT_CHUNK_SIZE = 500;
  private static final String RESOLVE_API_PATH = "/v2/resolve";

  private final int chunkSize;
  private final HttpClient httpClient;
  private final LogWrapper logWrapper;
  private final AsyncConcurrencyGate concurrencyGate;

  public ReconClient(HttpClient httpClient, LogWrapper logWrapper) {
    this(httpClient, logWrapper, DEFAULT_CHUNK_SIZE);
  }

  public ReconClient(HttpClient httpClient, LogWrapper logWrapper, int chunkSize) {
    this(httpClient, logWrapper, chunkSize, ApiHelper.getConfiguredApiConcurrency());
  }

  ReconClient(HttpClient httpClient, LogWrapper logWrapper, int chunkSize, int maxConcurrency) {
    this.httpClient = httpClient;
    this.logWrapper = logWrapper;
    this.chunkSize = Math.max(1, chunkSize);
    this.concurrencyGate = new AsyncConcurrencyGate(Math.max(1, maxConcurrency));
  }

  public ResolveResponse resolve(ResolveRequest request) {
    try {
      return resolveAsync(request).get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      logger.error("Interrupted while resolving nodes.", e);
      logFailedApiCall("Interrupted: " + e.getMessage(), RESOLVE_API_PATH);
      return ResolveResponse.getDefaultInstance();
    } catch (Exception e) {
      logger.error("Error resolving nodes.", e);
      logFailedApiCall(e.getMessage(), RESOLVE_API_PATH);
      return ResolveResponse.getDefaultInstance();
    }
  }

  public CompletableFuture<ResolveResponse> resolveAsync(ResolveRequest request) {
    ResolveResponse defaultResponse = ResolveResponse.getDefaultInstance();
    if (request.getNodesCount() < 1) {
      return CompletableFuture.completedFuture(defaultResponse);
    }

    // Partition request into chunkSize batches.
    // e.g. if chunkSize = 2 then:
    // Request(N1, N2, N3) will be chunked into [Request(N1, N2), Request(N3)]
    List<ResolveRequest> chunkedRequests =
        partition(request.getNodesList(), chunkSize).stream()
            .map(chunk -> request.toBuilder().clearNodes().addAllNodes(chunk).build())
            .collect(toList());

    // Call API for each chunked request with bounded concurrency.
    List<CompletableFuture<ResolveResponse>> chunkedResponseFutures =
        chunkedRequests.stream()
            .map(chunkedRequest -> callApi(chunkedRequest, defaultResponse))
            .collect(toList());

    // Convert List of response futures to Future of list of responses
    CompletableFuture<List<ResolveResponse>> futureOfChunkedResponses =
        toFutureOfList(chunkedResponseFutures);

    // Aggregate chunked responses and return the aggregated response.
    // e.g. [Response(E1, E2), Response(E3)] will be aggregated into Response(E1, E2, E3)
    return futureOfChunkedResponses.thenApply(
        chunkedResponses ->
            ResolveResponse.newBuilder()
                .addAllEntities(
                    chunkedResponses.stream()
                        .flatMap(chunkedResponse -> chunkedResponse.getEntitiesList().stream())
                        .collect(toList()))
                .build());
  }

  private <T extends Message> CompletableFuture<T> callApi(
      Message requestMessage, T responseDefaultInstance) {
    if (logWrapper != null) {
      logWrapper.incrementInfoCounterBy(NUM_API_CALLS_COUNTER, 1);
    }
    HttpRequest request;
    try {
      request = buildRequest(requestMessage, DcApiConfigs.getConfig());
    } catch (RuntimeException e) {
      logger.error("Failed to build DC resolution request.", e);
      logFailedApiCall(e.getMessage(), RESOLVE_API_PATH);
      return CompletableFuture.completedFuture(responseDefaultInstance);
    }
    return concurrencyGate.submit(() -> sendWithRetries(request, responseDefaultInstance, 0));
  }

  private <T extends Message> CompletableFuture<T> sendWithRetries(
      HttpRequest request, T responseDefaultInstance, int attempt) {
    int maxRetries = ApiHelper.getMaxRetries();
    CompletableFuture<HttpResponse<String>> sendFuture;
    try {
      sendFuture = httpClient.sendAsync(request, BodyHandlers.ofString());
    } catch (RuntimeException e) {
      logger.error("DC resolution API call to {} failed to start", request.uri(), e);
      logFailedApiCall(e.getMessage(), request.uri().toString());
      return CompletableFuture.completedFuture(responseDefaultInstance);
    }

    return sendFuture
        .handle(
            (response, throwable) -> {
              if (throwable != null) {
                Throwable cause = unwrapCompletionException(throwable);
                if (cause instanceof IOException && attempt < maxRetries) {
                  long delayMs = computeBackoffMillis(attempt);
                  logger.warn(
                      "DC resolution API call to {} failed; retrying in {} ms (attempt {}/{}): {}",
                      request.uri(),
                      delayMs,
                      attempt + 2,
                      maxRetries + 1,
                      cause.getMessage());
                  return scheduleRetry(request, responseDefaultInstance, attempt + 1, delayMs);
                }
                logger.error("DC resolution API call to {} failed", request.uri(), cause);
                logFailedApiCall(
                    cause.getClass().getSimpleName() + ": " + cause.getMessage(),
                    request.uri().toString());
                return CompletableFuture.completedFuture(responseDefaultInstance);
              }

              int status = response.statusCode();
              if (status == 200) {
                return CompletableFuture.completedFuture(
                    parseResponse(request, response.body(), responseDefaultInstance));
              }

              if (ApiHelper.isRetryableHttpStatus(status) && attempt < maxRetries) {
                long delayMs = computeBackoffMillis(attempt);
                logger.warn(
                    "DC resolution API call to {} returned HTTP {}; retrying in {} ms"
                        + " (attempt {}/{})",
                    request.uri(),
                    status,
                    delayMs,
                    attempt + 2,
                    maxRetries + 1);
                return scheduleRetry(request, responseDefaultInstance, attempt + 1, delayMs);
              }

              logger.error(
                  "DC resolution API call to {} failed with HTTP {}: [{}]",
                  request.uri(),
                  status,
                  excerpt(response.body()));
              logFailedApiCall("HTTP " + status, request.uri().toString());
              return CompletableFuture.completedFuture(responseDefaultInstance);
            })
        .thenCompose(future -> future);
  }

  private <T extends Message> CompletableFuture<T> scheduleRetry(
      HttpRequest request, T responseDefaultInstance, int nextAttempt, long delayMs) {
    Executor delayed = CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS);
    return CompletableFuture.supplyAsync(() -> null, delayed)
        .thenCompose(ignored -> sendWithRetries(request, responseDefaultInstance, nextAttempt));
  }

  @SuppressWarnings("unchecked")
  private <T extends Message> T parseResponse(
      HttpRequest request, String responseBody, T responseDefaultInstance) {
    String trimmed = responseBody == null ? "" : responseBody.trim();
    Message.Builder responseMessageBuilder = responseDefaultInstance.newBuilderForType();
    try {
      fromJson(trimmed, responseMessageBuilder);
      return (T) responseMessageBuilder.build();
    } catch (RuntimeException e) {
      logger.error(
          "DC resolution API call to {} returned invalid JSON: [{}]",
          request.uri(),
          excerpt(trimmed),
          e);
      if (logWrapper != null) {
        logWrapper.addEntry(
            Debug.Log.Level.LEVEL_ERROR,
            INVALID_RESPONSE_COUNTER,
            "Invalid JSON response from DC resolution API :: uri: '"
                + request.uri()
                + "', error: '"
                + e.getMessage()
                + "'",
            "",
            -1L);
      }
      return responseDefaultInstance;
    }
  }

  private void logFailedApiCall(String reason, String uri) {
    if (logWrapper == null) {
      return;
    }
    logWrapper.addEntry(
        Debug.Log.Level.LEVEL_ERROR,
        FAILED_API_CALL_COUNTER,
        "DC resolution API call failed :: reason: '" + reason + "', uri: '" + uri + "'",
        "",
        -1L);
  }

  private static long computeBackoffMillis(int attempt) {
    long initialMs = Math.max(1L, ApiHelper.getRetryInitialDelay().toMillis());
    long maxMs = Math.max(initialMs, ApiHelper.getRetryMaxDelay().toMillis());
    int shift = Math.min(attempt, 30);
    long delay = initialMs << shift;
    if (delay <= 0L || delay > maxMs) {
      return maxMs;
    }
    return delay;
  }

  private static Throwable unwrapCompletionException(Throwable t) {
    Throwable cur = t;
    while (cur instanceof CompletionException && cur.getCause() != null) {
      cur = cur.getCause();
    }
    return cur;
  }

  private static String excerpt(String body) {
    if (body == null) {
      return "";
    }
    return body.length() > 500 ? body.substring(0, 500) + "..." : body;
  }

  static HttpRequest buildRequest(Message requestMessage, DcApiConfig config) {
    HttpRequest.Builder requestBuilder =
        HttpRequest.newBuilder(URI.create(config.apiRoot() + RESOLVE_API_PATH))
            .version(HTTP_1_1)
            .timeout(ApiHelper.getConfiguredApiTimeout())
            .header("accept", "application/json")
            .POST(BodyPublishers.ofString(toJson(requestMessage)));
    if (!config.apiKey().isEmpty()) {
      requestBuilder.header("x-api-key", config.apiKey());
    }
    return requestBuilder.build();
  }

  private static <T> CompletableFuture<List<T>> toFutureOfList(List<CompletableFuture<T>> futures) {
    return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
        .thenApply(v -> futures.stream().map(CompletableFuture::join).collect(Collectors.toList()));
  }

  private static String toJson(Message message) {
    try {
      return msgToJson(message);
    } catch (InvalidProtocolBufferException e) {
      throw new RuntimeException(String.format("Unable to convert proto to json:\n%s", message), e);
    }
  }

  private static void fromJson(String json, Message.Builder builder) {
    try {
      JsonFormat.parser().merge(json, builder);
    } catch (InvalidProtocolBufferException e) {
      throw new RuntimeException(e);
    }
  }

  // Bounds simultaneous async HTTP requests using a Semaphore plus a non-blocking FIFO queue so
  // resolveAsync never blocks the caller thread and never fans out unbounded requests.
  private static final class AsyncConcurrencyGate {
    private final Semaphore permits;
    private final Object queueLock = new Object();
    private final Deque<Runnable> waitQueue = new ArrayDeque<>();
    private final ThreadLocal<Deque<Runnable>> localTrampoline = new ThreadLocal<>();

    AsyncConcurrencyGate(int maxConcurrency) {
      this.permits = new Semaphore(maxConcurrency);
    }

    <T> CompletableFuture<T> submit(Supplier<CompletableFuture<T>> taskSupplier) {
      CompletableFuture<T> result = new CompletableFuture<>();
      Runnable runner =
          () -> {
            CompletableFuture<T> inner;
            try {
              inner = taskSupplier.get();
            } catch (Throwable t) {
              releaseOrStartNext();
              result.completeExceptionally(t);
              return;
            }
            inner.whenComplete(
                (value, error) -> {
                  releaseOrStartNext();
                  if (error != null) {
                    result.completeExceptionally(error);
                  } else {
                    result.complete(value);
                  }
                });
          };

      boolean acquired = false;
      synchronized (queueLock) {
        if (waitQueue.isEmpty() && permits.tryAcquire()) {
          acquired = true;
        } else {
          waitQueue.addLast(runner);
        }
      }
      if (acquired) {
        runTrampolined(runner);
      }
      return result;
    }

    private void releaseOrStartNext() {
      Runnable next;
      synchronized (queueLock) {
        next = waitQueue.pollFirst();
        if (next == null) {
          permits.release();
          return;
        }
      }
      // Run next queued task on the transferred permit.
      runTrampolined(next);
    }

    private void runTrampolined(Runnable task) {
      Deque<Runnable> local = localTrampoline.get();
      if (local != null) {
        local.addLast(task);
        return;
      }
      local = new ArrayDeque<>();
      local.addLast(task);
      localTrampoline.set(local);
      try {
        Runnable current;
        while ((current = local.pollFirst()) != null) {
          current.run();
        }
      } finally {
        localTrampoline.remove();
      }
    }
  }
}
