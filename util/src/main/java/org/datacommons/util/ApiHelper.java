package org.datacommons.util;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import dev.failsafe.Failsafe;
import dev.failsafe.FailsafeException;
import dev.failsafe.RetryPolicy;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.*;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

// This class is a collection of static methods to help with communicating with
// the Data Commons API.
public class ApiHelper {
  private static final Logger logger = LogManager.getLogger(ApiHelper.class);
  private static final Gson GSON = new Gson();
  private static final String NODE_API_PATH = "/v2/node";

  public static final String API_CONCURRENCY_PROP = "dc.import.apiConcurrency";
  public static final String API_TIMEOUT_SEC_PROP = "dc.import.apiTimeoutSec";
  public static final String API_CONNECT_TIMEOUT_SEC_PROP = "dc.import.apiConnectTimeoutSec";

  public static final int DEFAULT_API_CONCURRENCY = 8;
  public static final int DEFAULT_API_TIMEOUT_SECONDS = 60;
  public static final int DEFAULT_API_CONNECT_TIMEOUT_SECONDS = 15;

  static final Set<Integer> RETRYABLE_HTTP_STATUSES = Set.of(408, 429, 500, 502, 503, 504);

  // Retry configuration
  private static boolean ENABLE_RETRIES = true;
  private static int MAX_RETRIES = 3;
  private static int INITIAL_RETRY_DELAY_SECONDS = 1;
  private static int MAX_RETRY_DELAY_SECONDS = 8;
  // Package-private overrides for fast unit testing (<= 0 uses the *_SECONDS defaults above).
  static volatile long retryInitialDelayMillisOverride = -1L;
  static volatile long retryMaxDelayMillisOverride = -1L;

  enum FetchFailureKind {
    NONE,
    // Non-retryable 4xx client/auth errors (e.g., 400, 401, 403, 404, 422).
    PERMANENT_CLIENT_ERROR,
    // Transient or server-side errors after retries exhausted (e.g., 408, 429, 5xx) or other
    // unexpected non-200 status codes.
    TRANSIENT_OR_SERVER_ERROR,
    // HTTP 200 response missing required "data" payload.
    MALFORMED_RESPONSE
  }

  static final class FetchResult {
    final Map<String, List<V2NodeResponse.NodeInfo>> propertyValuesByNode;
    final FetchFailureKind failureKind;
    final int httpStatus;

    private FetchResult(
        Map<String, List<V2NodeResponse.NodeInfo>> propertyValuesByNode,
        FetchFailureKind failureKind,
        int httpStatus) {
      this.propertyValuesByNode = propertyValuesByNode;
      this.failureKind = failureKind;
      this.httpStatus = httpStatus;
    }

    static FetchResult success(Map<String, List<V2NodeResponse.NodeInfo>> propertyValuesByNode) {
      return new FetchResult(propertyValuesByNode, FetchFailureKind.NONE, 200);
    }

    static FetchResult failure(FetchFailureKind failureKind, int httpStatus) {
      return new FetchResult(null, failureKind, httpStatus);
    }

    boolean isSuccess() {
      return failureKind == FetchFailureKind.NONE;
    }
  }

  /**
   * Creates a default {@link HttpClient} with configured connect timeout (default 15s, overridable
   * via {@code -Ddc.import.apiConnectTimeoutSec}) and HTTP/1.1.
   */
  public static HttpClient newDefaultHttpClient() {
    return HttpClient.newBuilder()
        .connectTimeout(getConfiguredConnectTimeout())
        .version(HttpClient.Version.HTTP_1_1)
        .build();
  }

  public static int getConfiguredApiConcurrency() {
    return parsePositiveIntProperty(API_CONCURRENCY_PROP, DEFAULT_API_CONCURRENCY);
  }

  public static Duration getConfiguredApiTimeout() {
    return Duration.ofSeconds(
        parsePositiveIntProperty(API_TIMEOUT_SEC_PROP, DEFAULT_API_TIMEOUT_SECONDS));
  }

  public static Duration getConfiguredConnectTimeout() {
    return Duration.ofSeconds(
        parsePositiveIntProperty(
            API_CONNECT_TIMEOUT_SEC_PROP, DEFAULT_API_CONNECT_TIMEOUT_SECONDS));
  }

  private static int parsePositiveIntProperty(String propertyName, int defaultValue) {
    String raw = System.getProperty(propertyName);
    if (raw == null || raw.isBlank()) {
      return defaultValue;
    }
    try {
      int parsed = Integer.parseInt(raw.trim());
      if (parsed > 0) {
        return parsed;
      }
      logger.warn(
          "Ignoring non-positive value '{}' for -D{}; using default {}",
          raw,
          propertyName,
          defaultValue);
    } catch (NumberFormatException e) {
      logger.warn(
          "Ignoring invalid integer '{}' for -D{}; using default {}",
          raw,
          propertyName,
          defaultValue);
    }
    return defaultValue;
  }

  static boolean isPermanentClientError(int statusCode) {
    return statusCode >= 400 && statusCode < 500 && statusCode != 408 && statusCode != 429;
  }

  static boolean isRetryableHttpStatus(int statusCode) {
    return RETRYABLE_HTTP_STATUSES.contains(statusCode);
  }

  static Duration getRetryInitialDelay() {
    long override = retryInitialDelayMillisOverride;
    return override > 0
        ? Duration.ofMillis(override)
        : Duration.ofSeconds(INITIAL_RETRY_DELAY_SECONDS);
  }

  static Duration getRetryMaxDelay() {
    long override = retryMaxDelayMillisOverride;
    return override > 0 ? Duration.ofMillis(override) : Duration.ofSeconds(MAX_RETRY_DELAY_SECONDS);
  }

  static int getMaxRetries() {
    return ENABLE_RETRIES ? MAX_RETRIES : 0;
  }

  // calls the Data Commons API to get the given property for the given list of nodes
  // if the call is succesful, returns the contents of the "payload" field as a JsonObject
  // if the call fails, or the response does not have a "payload" field, returns null.
  // API documentation: https://docs.datacommons.org/api/rest/property_value.html
  public static JsonObject fetchPropertyValues(
      HttpClient httpClient, List<String> nodes, String property)
      throws IOException, InterruptedException {
    FetchResult result = fetchPropertyValuesDetailed(httpClient, nodes, property);
    if (!result.isSuccess()) {
      return null;
    }
    return convertToLegacyFormat(result.propertyValuesByNode, nodes);
  }

  static FetchResult fetchPropertyValuesDetailed(
      HttpClient httpClient, List<String> nodes, String property)
      throws IOException, InterruptedException {
    DcApiConfig config = DcApiConfigs.getConfig();
    Map<String, List<V2NodeResponse.NodeInfo>> propertyValuesByNode = new HashMap<>();
    String nextToken = null;
    do {
      PageFetchResult pageResult =
          fetchPropertyValuesPage(httpClient, nodes, property, nextToken, config);
      if (!pageResult.isSuccess()) {
        return FetchResult.failure(pageResult.failureKind, pageResult.httpStatus);
      }

      mergePropertyValues(propertyValuesByNode, pageResult.page, property);
      nextToken = pageResult.page.nextToken;
    } while (nextToken != null && !nextToken.isEmpty());

    return FetchResult.success(propertyValuesByNode);
  }

  private static final class PageFetchResult {
    final V2NodeResponse page;
    final FetchFailureKind failureKind;
    final int httpStatus;

    private PageFetchResult(V2NodeResponse page, FetchFailureKind failureKind, int httpStatus) {
      this.page = page;
      this.failureKind = failureKind;
      this.httpStatus = httpStatus;
    }

    static PageFetchResult success(V2NodeResponse page) {
      return new PageFetchResult(page, FetchFailureKind.NONE, 200);
    }

    static PageFetchResult failure(FetchFailureKind failureKind, int httpStatus) {
      return new PageFetchResult(null, failureKind, httpStatus);
    }

    boolean isSuccess() {
      return failureKind == FetchFailureKind.NONE;
    }
  }

  private static PageFetchResult fetchPropertyValuesPage(
      HttpClient httpClient,
      List<String> nodes,
      String property,
      String nextToken,
      DcApiConfig config)
      throws IOException, InterruptedException {
    String requestBody = buildPropertyValuesBody(nodes, property, nextToken);
    var request = buildPropertyValuesRequest(requestBody, config);

    // maxRetries = 0 means no retries (only initial attempt)
    // maxRetries = 3 means 4 total attempts (1 initial + 3 retries)
    int maxRetries = getMaxRetries();
    Duration initialDelay = getRetryInitialDelay();
    Duration maxDelay = getRetryMaxDelay();
    if (maxDelay.compareTo(initialDelay) < 0) {
      maxDelay = initialDelay;
    }

    RetryPolicy<HttpResponse<String>> retryPolicy =
        RetryPolicy.<HttpResponse<String>>builder()
            .handle(IOException.class)
            .handleResultIf(response -> isRetryableHttpStatus(response.statusCode()))
            .withMaxRetries(maxRetries)
            // Exponential backoff: 1s, 2s, 4s, 8s, 8s... (doubles each retry, capped at
            // MAX_RETRY_DELAY_SECONDS)
            .withBackoff(initialDelay, maxDelay)
            .onRetry(
                event ->
                    logger.warn(
                        "DC API call to {} failed; retrying (attempt {}/{}): {}",
                        request.uri(),
                        event.getAttemptCount() + 1,
                        maxRetries + 1,
                        event.getLastException() != null
                            ? event.getLastException().getMessage()
                            : "HTTP " + event.getLastResult().statusCode()))
            .build();

    HttpResponse<String> response = null;
    try {
      response =
          Failsafe.with(retryPolicy)
              .get(() -> httpClient.send(request, HttpResponse.BodyHandlers.ofString()));

      int status = response.statusCode();
      if (status != 200) {
        logFailure(request, requestBody, response, "Unexpected HTTP status", null);
        FetchFailureKind kind =
            isPermanentClientError(status)
                ? FetchFailureKind.PERMANENT_CLIENT_ERROR
                : FetchFailureKind.TRANSIENT_OR_SERVER_ERROR;
        return PageFetchResult.failure(kind, status);
      }

      V2NodeResponse v2Response = GSON.fromJson(response.body().trim(), V2NodeResponse.class);
      if (v2Response == null || v2Response.data == null) {
        logFailure(request, requestBody, response, "Missing response data", null);
        return PageFetchResult.failure(FetchFailureKind.MALFORMED_RESPONSE, status);
      }
      return PageFetchResult.success(v2Response);
    } catch (Exception e) {
      logFailure(request, requestBody, response, "Request or response parsing failed", e);
      if (e instanceof FailsafeException && e.getCause() instanceof IOException cause) {
        throw cause;
      }
      if (e instanceof FailsafeException && e.getCause() instanceof InterruptedException cause) {
        throw cause;
      }
      throw e;
    }
  }

  private static void logFailure(
      HttpRequest request,
      String requestBody,
      HttpResponse<String> response,
      String reason,
      Exception exception) {
    String responseBody = response == null ? "" : response.body();
    logger.error(
        "DC API call to {} failed: {}; HTTP status={}; request body length={} chars: [{}]; response body length={} chars: [{}]",
        request.uri(),
        reason,
        response == null ? "no response" : response.statusCode(),
        requestBody.length(),
        bodyExcerpt(requestBody),
        responseBody.length(),
        bodyExcerpt(responseBody),
        exception);
  }

  private static String bodyExcerpt(String body) {
    return body.length() > 500 ? body.substring(0, 500) + "..." : body;
  }

  private static String buildPropertyValuesBody(
      List<String> nodes, String property, String nextToken) {
    JsonArray dcids = new JsonArray();
    for (var node : nodes) {
      dcids.add(node);
    }

    JsonObject arg = new JsonObject();
    arg.add("nodes", dcids);
    // V2 uses -> for out-edges, which is equivalent to direction: "out" in V1
    arg.addProperty("property", "->" + property);
    if (nextToken != null && !nextToken.isEmpty()) {
      arg.addProperty("nextToken", nextToken);
    }
    return arg.toString();
  }

  static HttpRequest buildPropertyValuesRequest(String requestBody, DcApiConfig config) {
    var requestBuilder =
        HttpRequest.newBuilder(URI.create(config.apiRoot() + NODE_API_PATH))
            .version(HttpClient.Version.HTTP_1_1)
            .timeout(getConfiguredApiTimeout())
            .header("accept", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(requestBody));

    if (!config.apiKey().isEmpty()) {
      requestBuilder.header("x-api-key", config.apiKey());
    }
    return requestBuilder.build();
  }

  private static void mergePropertyValues(
      Map<String, List<V2NodeResponse.NodeInfo>> propertyValuesByNode,
      V2NodeResponse page,
      String property) {
    for (Map.Entry<String, V2NodeResponse.NodeData> entry : page.data.entrySet()) {
      V2NodeResponse.NodeData nodeData = entry.getValue();
      if (nodeData == null || nodeData.arcs == null) continue;

      V2NodeResponse.ArcData arcData = nodeData.arcs.get(property);
      if (arcData == null || arcData.nodes == null) continue;

      propertyValuesByNode
          .computeIfAbsent(entry.getKey(), unused -> new ArrayList<>())
          .addAll(arcData.nodes);
    }
  }

  static JsonObject convertToLegacyFormat(
      Map<String, List<V2NodeResponse.NodeInfo>> propertyValuesByNode, List<String> nodes) {
    JsonObject legacyFormat = new JsonObject();
    // Iterate over requested nodes to ensure each has an entry in the response,
    // even if empty. This is required by callers like ExistenceChecker.
    for (String dcid : nodes) {
      JsonObject outWrapper = new JsonObject();
      JsonArray outArray = new JsonArray();
      outWrapper.add("out", outArray);
      legacyFormat.add(dcid, outWrapper);

      List<V2NodeResponse.NodeInfo> propertyValues = propertyValuesByNode.get(dcid);
      if (propertyValues == null) continue;

      for (V2NodeResponse.NodeInfo node : propertyValues) {
        outArray.add(createOutObject(node));
      }
    }
    return legacyFormat;
  }

  private static JsonObject createOutObject(V2NodeResponse.NodeInfo node) {
    JsonObject outObj = new JsonObject();
    if (node.dcid != null) {
      outObj.addProperty("dcid", node.dcid);
    } else if (node.value != null) {
      outObj.addProperty("value", node.value);
    }
    return outObj;
  }
}
