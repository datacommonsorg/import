package org.datacommons.util;

import static org.datacommons.util.Vocabulary.LATITUDE;
import static org.datacommons.util.Vocabulary.LONGITUDE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.rmi.UnexpectedException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;
import org.datacommons.proto.Mcf.McfGraph.PropertyValues;
import org.datacommons.proto.Resolve.ResolveRequest;
import org.datacommons.proto.Resolve.ResolveResponse;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Offline unit tests for {@link ApiHelper} configuration/timeouts, {@link ReconClient} bounded
 * concurrency & retries, and {@link ExternalIdResolver} concurrent lock-free submission/resolution.
 */
public class ReconAndResolverOfflineTest {
  private static final Gson GSON = new Gson();

  private HttpServer server;
  private ExecutorService serverExecutor;
  private HttpClient httpClient;
  private volatile RequestHandler activeHandler;

  @FunctionalInterface
  private interface RequestHandler {
    ResponseSpec handle(String requestBody) throws Exception;
  }

  private static final class ResponseSpec {
    final int status;
    final String body;

    ResponseSpec(int status, String body) {
      this.status = status;
      this.body = body;
    }
  }

  @Before
  public void setUp() throws Exception {
    ExternalIdResolver.MAX_RESOLUTION_BATCH_IDS = 500;
    ApiHelper.retryInitialDelayMillisOverride = 10L;
    ApiHelper.retryMaxDelayMillisOverride = 40L;

    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    serverExecutor = Executors.newFixedThreadPool(16);
    server.setExecutor(serverExecutor);
    server.createContext("/v2/resolve", this::handleResolveRequest);
    server.start();

    String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    DcApiConfigs.setConfigOverrideForTest(new DcApiConfig(baseUrl, "test-key"));
    httpClient = ApiHelper.newDefaultHttpClient();
  }

  @After
  public void tearDown() {
    DcApiConfigs.clearConfigOverrideForTest();
    ExternalIdResolver.MAX_RESOLUTION_BATCH_IDS = 500;
    ApiHelper.retryInitialDelayMillisOverride = -1L;
    ApiHelper.retryMaxDelayMillisOverride = -1L;
    System.clearProperty(ApiHelper.API_CONCURRENCY_PROP);
    System.clearProperty(ApiHelper.API_TIMEOUT_SEC_PROP);
    System.clearProperty(ApiHelper.API_CONNECT_TIMEOUT_SEC_PROP);
    if (server != null) {
      server.stop(0);
    }
    if (serverExecutor != null) {
      serverExecutor.shutdownNow();
    }
  }

  private void handleResolveRequest(HttpExchange exchange) throws IOException {
    try {
      String reqBody = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
      ResponseSpec spec = activeHandler.handle(reqBody);
      byte[] bytes = spec.body.getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set("Content-Type", "application/json");
      exchange.sendResponseHeaders(spec.status, bytes.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(bytes);
      }
    } catch (Exception e) {
      byte[] bytes = ("{\"error\":\"" + e.getMessage() + "\"}").getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(500, bytes.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(bytes);
      }
    } finally {
      exchange.close();
    }
  }

  @Test
  public void testApiHelperTimeoutsAndConfigProperties() {
    // Defaults
    assertEquals(ApiHelper.DEFAULT_API_CONCURRENCY, ApiHelper.getConfiguredApiConcurrency());
    assertEquals(Duration.ofSeconds(60), ApiHelper.getConfiguredApiTimeout());
    assertEquals(Duration.ofSeconds(15), ApiHelper.getConfiguredConnectTimeout());

    HttpRequest defaultNodeReq =
        ApiHelper.buildPropertyValuesRequest(
            "{}", new DcApiConfig("https://api.datacommons.org", "k"));
    assertEquals(Duration.ofSeconds(60), defaultNodeReq.timeout().orElseThrow());

    HttpRequest defaultResolveReq =
        ReconClient.buildRequest(
            ResolveRequest.newBuilder().addNodes("IN").setProperty("<-isoCode->dcid").build(),
            new DcApiConfig("https://api.datacommons.org", "k"));
    assertEquals(Duration.ofSeconds(60), defaultResolveReq.timeout().orElseThrow());

    HttpClient defaultClient = ApiHelper.newDefaultHttpClient();
    assertEquals(Duration.ofSeconds(15), defaultClient.connectTimeout().orElseThrow());

    // Overrides
    System.setProperty(ApiHelper.API_CONCURRENCY_PROP, "4");
    System.setProperty(ApiHelper.API_TIMEOUT_SEC_PROP, "12");
    System.setProperty(ApiHelper.API_CONNECT_TIMEOUT_SEC_PROP, "7");
    assertEquals(4, ApiHelper.getConfiguredApiConcurrency());
    assertEquals(Duration.ofSeconds(12), ApiHelper.getConfiguredApiTimeout());
    assertEquals(Duration.ofSeconds(7), ApiHelper.getConfiguredConnectTimeout());
    assertEquals(
        Duration.ofSeconds(7), ApiHelper.newDefaultHttpClient().connectTimeout().orElseThrow());

    // Invalid overrides fall back cleanly
    System.setProperty(ApiHelper.API_CONCURRENCY_PROP, "-3");
    System.setProperty(ApiHelper.API_TIMEOUT_SEC_PROP, "notanint");
    assertEquals(ApiHelper.DEFAULT_API_CONCURRENCY, ApiHelper.getConfiguredApiConcurrency());
    assertEquals(Duration.ofSeconds(60), ApiHelper.getConfiguredApiTimeout());
  }

  @Test
  public void testReconClientBoundsConcurrency() {
    AtomicInteger inFlight = new AtomicInteger(0);
    AtomicInteger maxInFlight = new AtomicInteger(0);

    activeHandler =
        reqBody -> {
          int cur = inFlight.incrementAndGet();
          maxInFlight.accumulateAndGet(cur, Math::max);
          try {
            Thread.sleep(35);
            JsonObject req = GSON.fromJson(reqBody, JsonObject.class);
            JsonArray entities = new JsonArray();
            for (JsonElement elem : req.getAsJsonArray("nodes")) {
              String node = elem.getAsString();
              JsonObject entity = new JsonObject();
              entity.addProperty("node", node);
              JsonArray candidates = new JsonArray();
              JsonObject cand = new JsonObject();
              cand.addProperty("dcid", "dcid/" + node);
              candidates.add(cand);
              entity.add("candidates", candidates);
              entities.add(entity);
            }
            JsonObject resp = new JsonObject();
            resp.add("entities", entities);
            return new ResponseSpec(200, resp.toString());
          } finally {
            inFlight.decrementAndGet();
          }
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    ReconClient client =
        new ReconClient(httpClient, lw, /* chunkSize= */ 2, /* maxConcurrency= */ 4);

    ResolveRequest.Builder reqBuilder = ResolveRequest.newBuilder().setProperty("<-isoCode->dcid");
    for (int i = 0; i < 40; i++) {
      reqBuilder.addNodes("N" + i);
    }

    ResolveResponse response = client.resolve(reqBuilder.build());
    assertEquals(40, response.getEntitiesCount());
    for (int i = 0; i < 40; i++) {
      assertEquals("N" + i, response.getEntities(i).getNode());
      assertEquals("dcid/N" + i, response.getEntities(i).getCandidates(0).getDcid());
    }
    assertTrue(
        "Expected parallel execution (maxInFlight >= 2), got " + maxInFlight.get(),
        maxInFlight.get() >= 2);
    assertTrue(
        "Expected strictly bounded concurrency (<= 4), got " + maxInFlight.get(),
        maxInFlight.get() <= 4);
    assertEquals(
        20L,
        getCounter(lw.getLog(), Debug.Log.Level.LEVEL_INFO, ReconClient.NUM_API_CALLS_COUNTER));
  }

  @Test
  public void testReconClientRetriesTransientErrorsAndHandlesPermanentErrorsGracefully() {
    // 1. Transient 503 recovers on 3rd attempt
    AtomicInteger attempts = new AtomicInteger(0);
    activeHandler =
        reqBody -> {
          if (attempts.incrementAndGet() <= 2) {
            return new ResponseSpec(503, "Unavailable");
          }
          return new ResponseSpec(
              200,
              "{\"entities\":[{\"node\":\"IN\",\"candidates\":[{\"dcid\":\"country/IND\"}]}]}");
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    ReconClient client = new ReconClient(httpClient, lw, 10, 4);
    ResolveResponse okResp =
        client.resolve(
            ResolveRequest.newBuilder().addNodes("IN").setProperty("<-isoCode->dcid").build());
    assertEquals(1, okResp.getEntitiesCount());
    assertEquals("country/IND", okResp.getEntities(0).getCandidates(0).getDcid());
    assertEquals(3, attempts.get());
    assertEquals(
        0L,
        getCounter(lw.getLog(), Debug.Log.Level.LEVEL_ERROR, ReconClient.FAILED_API_CALL_COUNTER));

    // 2. Permanent 403 does NOT retry and does NOT throw uncaught RuntimeException
    AtomicInteger calls403 = new AtomicInteger(0);
    activeHandler =
        reqBody -> {
          calls403.incrementAndGet();
          return new ResponseSpec(403, "{\"error\":\"Forbidden\"}");
        };

    LogWrapper lw403 = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    ReconClient client403 = new ReconClient(httpClient, lw403, 10, 4);
    ResolveResponse emptyResp =
        client403.resolve(
            ResolveRequest.newBuilder().addNodes("IN").setProperty("<-isoCode->dcid").build());
    assertEquals(0, emptyResp.getEntitiesCount());
    assertEquals(1, calls403.get());
    assertEquals(
        1L,
        getCounter(
            lw403.getLog(), Debug.Log.Level.LEVEL_ERROR, ReconClient.FAILED_API_CALL_COUNTER));

    // 3. Invalid JSON on 200 logs ReconClient_InvalidResponse without crashing
    activeHandler = reqBody -> new ResponseSpec(200, "{broken-json");
    LogWrapper lwBad = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    ReconClient clientBad = new ReconClient(httpClient, lwBad, 10, 4);
    ResolveResponse badResp =
        clientBad.resolve(
            ResolveRequest.newBuilder().addNodes("IN").setProperty("<-isoCode->dcid").build());
    assertEquals(0, badResp.getEntitiesCount());
    assertEquals(
        1L,
        getCounter(
            lwBad.getLog(), Debug.Log.Level.LEVEL_ERROR, ReconClient.INVALID_RESPONSE_COUNTER));

    // 4. Request timeout retries and logs ReconClient_FailedApiCall without crashing
    System.setProperty(ApiHelper.API_TIMEOUT_SEC_PROP, "1");
    CountDownLatch releaseSlow = new CountDownLatch(1);
    AtomicInteger timeoutAttempts = new AtomicInteger(0);
    activeHandler =
        reqBody -> {
          timeoutAttempts.incrementAndGet();
          releaseSlow.await(10, TimeUnit.SECONDS);
          return new ResponseSpec(200, "{\"entities\":[]}");
        };
    try {
      LogWrapper lwTimeout = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
      ReconClient clientTimeout = new ReconClient(httpClient, lwTimeout, 10, 4);
      ResolveResponse timeoutResp =
          clientTimeout.resolve(
              ResolveRequest.newBuilder().addNodes("IN").setProperty("<-isoCode->dcid").build());
      assertEquals(0, timeoutResp.getEntitiesCount());
      assertEquals(4, timeoutAttempts.get());
      assertEquals(
          1L,
          getCounter(
              lwTimeout.getLog(),
              Debug.Log.Level.LEVEL_ERROR,
              ReconClient.FAILED_API_CALL_COUNTER));
    } finally {
      releaseSlow.countDown();
      System.clearProperty(ApiHelper.API_TIMEOUT_SEC_PROP);
    }
  }

  @Test
  public void testExternalIdResolverConcurrentSubmissionsAndLockFreeResolution() throws Exception {
    activeHandler =
        reqBody -> {
          JsonObject req = GSON.fromJson(reqBody, JsonObject.class);
          String prop = req.get("property").getAsString();
          JsonArray entities = new JsonArray();
          for (JsonElement elem : req.getAsJsonArray("nodes")) {
            String val = elem.getAsString();
            JsonObject entity = new JsonObject();
            entity.addProperty("node", val);
            JsonArray candidates = new JsonArray();
            if (prop.equals("<-isoCode->dcid") && val.startsWith("ISO_")) {
              JsonObject c = new JsonObject();
              c.addProperty("dcid", "country/" + val);
              candidates.add(c);
            } else if (prop.equals("<-wikidataId->dcid") && val.startsWith("Q")) {
              JsonObject c = new JsonObject();
              c.addProperty("dcid", "wikidataId/" + val);
              candidates.add(c);
            } else if (prop.equals("<-geoCoordinate->dcid") && val.equals("51.5#-0.1")) {
              JsonObject c = new JsonObject();
              c.addProperty("dcid", "country/GBR");
              candidates.add(c);
            }
            entity.add("candidates", candidates);
            entities.add(entity);
          }
          JsonObject resp = new JsonObject();
          resp.add("entities", entities);
          return new ResponseSpec(200, resp.toString());
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    ExternalIdResolver.MAX_RESOLUTION_BATCH_IDS = 10;
    ExternalIdResolver resolver = new ExternalIdResolver(httpClient, true, false, lw);

    // Local side MCF entry
    PropertyValues localPlace =
        PropertyValues.newBuilder()
            .putPvs(Vocabulary.TYPE_OF, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, "Place"))
            .putPvs(Vocabulary.DCID, McfUtil.newValues(Mcf.ValueType.TEXT, "country/LOCAL"))
            .putPvs("isoCode", McfUtil.newValues(Mcf.ValueType.TEXT, "LOCAL_ISO"))
            .build();
    resolver.addLocalGraph(localPlace);

    // Calling resolveNode before drainRemoteCalls must still throw UnexpectedException.
    PropertyValues svObs = buildNode("StatVarObservation", Map.of());
    try {
      resolver.resolveNode("obs1", svObs);
      fail("Expected UnexpectedException before drainRemoteCalls()");
    } catch (UnexpectedException expected) {
      // expected
    }

    // 16 worker threads concurrently submit thousands of non-resolvable SVObs + resolvable places.
    int numThreads = 16;
    int nodesPerThread = 2000;
    ExecutorService pool = Executors.newFixedThreadPool(numThreads);
    CountDownLatch startGate = new CountDownLatch(1);
    List<Future<Void>> submitFutures = new ArrayList<>();
    PropertyValues latLngNode = buildNode("Place", Map.of(LATITUDE, "51.5", LONGITUDE, "-0.1"));

    for (int t = 0; t < numThreads; t++) {
      final int tid = t;
      submitFutures.add(
          pool.submit(
              (Callable<Void>)
                  () -> {
                    startGate.await();
                    for (int i = 0; i < nodesPerThread; i++) {
                      if (i % 20 == 0) {
                        String iso = "ISO_" + ((tid * 7 + i / 20) % 50);
                        resolver.submitNode(buildNode("Place", Map.of("isoCode", iso)));
                      } else if (i % 20 == 1) {
                        resolver.submitNode(buildNode("Place", Map.of("isoCode", "LOCAL_ISO")));
                      } else if (i % 20 == 2) {
                        resolver.submitNode(latLngNode);
                      } else {
                        resolver.submitNode(svObs);
                      }
                    }
                    return null;
                  }));
    }
    startGate.countDown();
    for (Future<Void> f : submitFutures) {
      f.get(30, TimeUnit.SECONDS);
    }

    resolver.drainRemoteCalls();

    // Calling submitNode after drainRemoteCalls must throw UnexpectedException.
    try {
      resolver.submitNode(svObs);
      fail("Expected UnexpectedException after drainRemoteCalls()");
    } catch (UnexpectedException expected) {
      // expected
    }

    // 16 worker threads concurrently resolve lock-free.
    List<Future<Void>> resolveFutures = new ArrayList<>();
    for (int t = 0; t < numThreads; t++) {
      final int tid = t;
      resolveFutures.add(
          pool.submit(
              (Callable<Void>)
                  () -> {
                    for (int i = 0; i < 50; i++) {
                      String iso = "ISO_" + ((tid + i) % 50);
                      assertEquals(
                          "country/" + iso,
                          resolver.resolveNode(
                              "n" + i, buildNode("Place", Map.of("isoCode", iso))));
                    }
                    assertEquals(
                        "country/LOCAL",
                        resolver.resolveNode(
                            "loc", buildNode("Place", Map.of("isoCode", "LOCAL_ISO"))));
                    assertEquals("country/GBR", resolver.resolveNode("geo", latLngNode));
                    assertEquals("", resolver.resolveNode("obs", svObs));
                    return null;
                  }));
    }
    for (Future<Void> f : resolveFutures) {
      f.get(30, TimeUnit.SECONDS);
    }
    pool.shutdown();

    // Unresolved external ID logs expected error.
    assertEquals("", resolver.resolveNode("unk", buildNode("Country", Map.of("isoCode", "ZZZ"))));
    assertTrue(
        TestUtil.checkLog(
            lw.getLog(),
            "Resolution_UnresolvedExternalId_isoCode",
            "Unresolved external ID :: id: 'ZZZ'"));
  }

  private static PropertyValues buildNode(String typeOf, Map<String, String> props) {
    PropertyValues.Builder node = PropertyValues.newBuilder();
    node.putPvs(Vocabulary.TYPE_OF, McfUtil.newValues(Mcf.ValueType.RESOLVED_REF, typeOf));
    for (Map.Entry<String, String> entry : props.entrySet()) {
      node.putPvs(entry.getKey(), McfUtil.newValues(Mcf.ValueType.TEXT, entry.getValue()));
    }
    return node.build();
  }

  private static long getCounter(Debug.Log log, Debug.Log.Level level, String counter) {
    Debug.Log.CounterSet cs = log.getLevelSummaryMap().get(level.name());
    if (cs == null) {
      return 0L;
    }
    return cs.getCountersMap().getOrDefault(counter, 0L);
  }
}
