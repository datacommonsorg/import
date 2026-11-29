package org.datacommons.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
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
import java.lang.ref.WeakReference;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.datacommons.proto.Debug;
import org.datacommons.proto.LogLocation;
import org.datacommons.proto.Mcf;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Offline unit tests for non-blocking async {@link ExistenceChecker} using a local HttpServer. */
public class ExistenceCheckerAsyncTest {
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
    ExistenceChecker.DC_CALL_BATCH_LIMIT = 1000;
    ApiHelper.retryInitialDelayMillisOverride = 10L;
    ApiHelper.retryMaxDelayMillisOverride = 40L;

    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    serverExecutor = Executors.newFixedThreadPool(16);
    server.setExecutor(serverExecutor);
    server.createContext("/v2/node", this::handleNodeRequest);
    server.start();

    String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
    DcApiConfigs.setConfigOverrideForTest(new DcApiConfig(baseUrl, "test-key"));
    httpClient = ApiHelper.newDefaultHttpClient();
  }

  @After
  public void tearDown() {
    DcApiConfigs.clearConfigOverrideForTest();
    ExistenceChecker.DC_CALL_BATCH_LIMIT = 1000;
    ApiHelper.retryInitialDelayMillisOverride = -1L;
    ApiHelper.retryMaxDelayMillisOverride = -1L;
    System.clearProperty(ApiHelper.API_TIMEOUT_SEC_PROP);
    if (server != null) {
      server.stop(0);
    }
    if (serverExecutor != null) {
      serverExecutor.shutdownNow();
    }
  }

  private void handleNodeRequest(HttpExchange exchange) throws IOException {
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

  private static String buildV2NodeResponse(
      String requestBody, Function<String, List<String>> dcidToArcDcids) {
    JsonObject req = GSON.fromJson(requestBody, JsonObject.class);
    String rawProp = req.get("property").getAsString();
    String prop = rawProp.startsWith("->") ? rawProp.substring(2) : rawProp;
    JsonArray nodes = req.getAsJsonArray("nodes");

    JsonObject data = new JsonObject();
    for (JsonElement elem : nodes) {
      String dcid = elem.getAsString();
      List<String> targets = dcidToArcDcids.apply(dcid);
      JsonObject nodeObj = new JsonObject();
      if (targets != null && !targets.isEmpty()) {
        JsonObject arcs = new JsonObject();
        JsonObject arcData = new JsonObject();
        JsonArray outNodes = new JsonArray();
        for (String t : targets) {
          JsonObject info = new JsonObject();
          info.addProperty("dcid", t);
          outNodes.add(info);
        }
        arcData.add("nodes", outNodes);
        arcs.add(prop, arcData);
        nodeObj.add("arcs", arcs);
      }
      data.add(dcid, nodeObj);
    }
    JsonObject resp = new JsonObject();
    resp.add("data", data);
    return resp.toString();
  }

  @Test
  public void testFastHitsSkippedTriplesAndLongCounterFlush() throws Exception {
    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    AtomicInteger httpCalls = new AtomicInteger(0);
    activeHandler =
        req -> {
          httpCalls.incrementAndGet();
          return new ResponseSpec(200, buildV2NodeResponse(req, dcid -> List.of("Thing")));
        };

    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw, 10, 4, 20L)) {
      checker.addLocalGraph(
          TestUtil.graphFromMcf(
              "Node: dcid:localProp\n"
                  + "typeOf: schema:Property\n"
                  + "rangeIncludes: schema:Place\n"));

      // Fast hit for local node increments counter once and issues zero HTTP calls.
      assertTrue(checker.tryFastNodeHit("localProp"));
      assertTrue(checker.tryFastNodeHit("localProp"));
      // Miss returns false without incrementing.
      assertFalse(checker.tryFastNodeHit("remoteNode"));
      assertFalse(checker.tryFastNodeHit(""));

      // Skipped domainIncludes triples return true WITHOUT incrementing Existence_NumChecks.
      assertTrue(checker.tryFastTripleHit("custom/prop", Vocabulary.DOMAIN_INCLUDES, "Place"));
      assertTrue(checker.tryFastTripleHit("count", Vocabulary.DOMAIN_INCLUDES, "Person"));

      // Local triple fast hit increments counter once.
      assertTrue(checker.tryFastTripleHit("localProp", Vocabulary.RANGE_INCLUDES, "Place"));
      // Missing triple returns false without incrementing.
      assertFalse(checker.tryFastTripleHit("localProp", Vocabulary.RANGE_INCLUDES, "Person"));

      checker.drainRemoteCalls();
      assertEquals(0, httpCalls.get());
      assertEquals(
          3L, getCounterLong(lw.getLog(), Debug.Log.Level.LEVEL_INFO, "Existence_NumChecks"));
    }

    // Verify flushLongCounter handles values exceeding Integer.MAX_VALUE (e.g., 2.64B on PM25).
    LogWrapper bigLog = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    long expectedBigCount = 2_640_000_000L;
    ExistenceChecker.flushLongCounter(
        bigLog, Debug.Log.Level.LEVEL_INFO, "Existence_NumChecks", expectedBigCount);
    ExistenceChecker.flushLongCounter(
        bigLog,
        Debug.Log.Level.LEVEL_WARNING,
        "Existence_MissingReference_Property",
        2_500_000_000L);
    assertEquals(
        expectedBigCount,
        getCounterLong(bigLog.getLog(), Debug.Log.Level.LEVEL_INFO, "Existence_NumChecks"));
    assertEquals(
        2_500_000_000L,
        getCounterLong(
            bigLog.getLog(), Debug.Log.Level.LEVEL_WARNING, "Existence_MissingReference_Property"));
  }

  @Test
  public void testCompactPendingDropsLogCbAndProtobufNodeBeforeApiCompletes() throws Exception {
    assertTrue(
        "Compact LogCb extraction should be active",
        ExistenceChecker.isCompactLogExtractionActive());

    CountDownLatch releaseServer = new CountDownLatch(1);
    CountDownLatch requestArrived = new CountDownLatch(1);
    activeHandler =
        req -> {
          requestArrived.countDown();
          releaseServer.await(5, TimeUnit.SECONDS);
          return new ResponseSpec(200, buildV2NodeResponse(req, dcid -> List.of()));
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw, 100, 4, 20L)) {
      WeakReference<?>[] refs = submitProtoBackedCheck(checker, lw);
      WeakReference<?> nodeRef = refs[0];
      WeakReference<?> logCbRef = refs[1];

      // Wait until the linger timer dispatches the batch and the server is holding it open.
      assertTrue(requestArrived.await(5, TimeUnit.SECONDS));

      // Both LogCb and the pinned PropertyValues protobuf should be eligible for GC right now.
      for (int i = 0; i < 20 && (nodeRef.get() != null || logCbRef.get() != null); i++) {
        System.gc();
        Thread.sleep(20);
      }
      assertNull("Pending check must not retain PropertyValues protobuf", nodeRef.get());
      assertNull("Pending check must not retain LogCb", logCbRef.get());

      releaseServer.countDown();
      checker.drainRemoteCalls();

      Debug.Log log = lw.getLog();
      assertEquals(
          1L,
          getCounterLong(
              log, Debug.Log.Level.LEVEL_WARNING, "Existence_MissingReference_Property"));
      assertEquals(1, log.getEntriesCount());
      Debug.Log.Entry entry = log.getEntries(0);
      assertEquals("Existence_MissingReference_Property", entry.getCounterKey());
      assertEquals(Debug.Log.Level.LEVEL_WARNING, entry.getLevel());
      assertEquals("sample.csv", entry.getLocation().getFile());
      assertEquals(42L, entry.getLocation().getLineNumber());
      assertEquals(
          "Failed reference existence check :: property-ref: 'missingProp', node: 'E:T->E0'",
          entry.getUserMessage());
    }
  }

  private static WeakReference<?>[] submitProtoBackedCheck(ExistenceChecker checker, LogWrapper lw)
      throws IOException, InterruptedException {
    Mcf.McfGraph.PropertyValues protoNode =
        Mcf.McfGraph.PropertyValues.newBuilder()
            .addLocations(LogLocation.Location.newBuilder().setFile("sample.csv").setLineNumber(42))
            .putPvs("payload", McfUtil.newValues(Mcf.ValueType.TEXT, "x".repeat(4096)))
            .build();
    LogCb cb =
        new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, protoNode)
            .setDetail(LogCb.PREF_KEY, "missingProp")
            .setDetail(LogCb.NODE_KEY, "E:T->E0")
            .setCounterSuffix(Vocabulary.PROPERTY_TYPE);
    checker.submitNodeCheck("missingProp", cb);
    return new WeakReference<?>[] {new WeakReference<>(protoNode), new WeakReference<>(cb)};
  }

  @Test
  public void testConcurrentMultiThreadedSubmissionsAndParallelBatching() throws Exception {
    AtomicInteger inFlight = new AtomicInteger(0);
    AtomicInteger maxInFlight = new AtomicInteger(0);
    AtomicInteger totalHttpCalls = new AtomicInteger(0);

    activeHandler =
        req -> {
          int cur = inFlight.incrementAndGet();
          maxInFlight.accumulateAndGet(cur, Math::max);
          totalHttpCalls.incrementAndGet();
          try {
            // Artificial latency so concurrent batches overlap.
            Thread.sleep(40);
            String body =
                buildV2NodeResponse(
                    req,
                    dcid -> {
                      // Even IDs exist; odd IDs (mod 10 == 9) are missing.
                      int idx = Integer.parseInt(dcid.substring("place/".length()));
                      return (idx % 10 == 9) ? List.of() : List.of("Place");
                    });
            return new ResponseSpec(200, body);
          } finally {
            inFlight.decrementAndGet();
          }
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    int numThreads = 16;
    int checksPerThread = 50_000;
    int distinctDcids = 1000; // 100 missing (idx % 10 == 9), 900 existing

    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw, 50, 8, 20L)) {
      ExecutorService workers = Executors.newFixedThreadPool(numThreads);
      CountDownLatch startGate = new CountDownLatch(1);
      List<Future<Long>> futures = new ArrayList<>();

      for (int t = 0; t < numThreads; t++) {
        final int threadId = t;
        Callable<Long> task =
            () -> {
              startGate.await();
              long localMissing = 0;
              for (int i = 0; i < checksPerThread; i++) {
                int id = (threadId * 31 + i) % distinctDcids;
                String dcid = "place/" + id;
                if (id % 10 == 9) {
                  localMissing++;
                }
                if (!checker.tryFastNodeHit(dcid)) {
                  LogCb cb =
                      new LogCb(lw, Debug.Log.Level.LEVEL_ERROR, "file_" + threadId + ".csv", i + 1)
                          .setDetail(LogCb.PREF_KEY, Vocabulary.OBSERVATION_ABOUT)
                          .setDetail(LogCb.NODE_KEY, dcid)
                          .setCounterSuffix(Vocabulary.OBSERVATION_ABOUT);
                  checker.submitNodeCheck(dcid, cb);
                }
              }
              return localMissing;
            };
        futures.add(workers.submit(task));
      }

      startGate.countDown();
      long expectedMissing = 0;
      for (Future<Long> f : futures) {
        expectedMissing += f.get(60, TimeUnit.SECONDS);
      }
      workers.shutdown();

      checker.drainRemoteCalls();

      Debug.Log log = lw.getLog();
      assertTrue(
          "Expected concurrent HTTP batches (maxInFlight >= 4), got " + maxInFlight.get(),
          maxInFlight.get() >= 4);
      assertTrue(
          "Concurrency must not exceed configured limit (8), got " + maxInFlight.get(),
          maxInFlight.get() <= 8);
      assertEquals(
          (long) numThreads * checksPerThread,
          getCounterLong(log, Debug.Log.Level.LEVEL_INFO, "Existence_NumChecks"));
      assertEquals(
          expectedMissing,
          getCounterLong(
              log, Debug.Log.Level.LEVEL_ERROR, "Existence_MissingReference_observationAbout"));

      long matchingEntries =
          log.getEntriesList().stream()
              .filter(e -> e.getCounterKey().equals("Existence_MissingReference_observationAbout"))
              .count();
      assertEquals(LogWrapper.MAX_MESSAGES_PER_COUNTER, matchingEntries);
    }
  }

  @Test
  public void testDeduplicationOf100kPendingRefsToSingleMissingDcid() throws Exception {
    CountDownLatch batchInFlight = new CountDownLatch(1);
    CountDownLatch releaseServer = new CountDownLatch(1);
    AtomicInteger httpCalls = new AtomicInteger(0);

    activeHandler =
        req -> {
          httpCalls.incrementAndGet();
          batchInFlight.countDown();
          releaseServer.await(10, TimeUnit.SECONDS);
          return new ResponseSpec(200, buildV2NodeResponse(req, dcid -> List.of()));
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw, 1000, 4, 20L)) {
      // Submit 100,000 references to one missing WARNING property and 50,000 to one missing ERROR
      // observationAbout while the single batch is pending/in-flight.
      for (int i = 0; i < 100_000; i++) {
        LogCb cb =
            new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "prop.csv", i + 1)
                .setDetail(LogCb.PREF_KEY, "missingProp")
                .setCounterSuffix(Vocabulary.PROPERTY_TYPE);
        checker.submitNodeCheck("missingProp", cb);
      }
      for (int i = 0; i < 50_000; i++) {
        LogCb cb =
            new LogCb(lw, Debug.Log.Level.LEVEL_ERROR, "obs.csv", i + 1)
                .setDetail(LogCb.PREF_KEY, Vocabulary.OBSERVATION_ABOUT)
                .setDetail(LogCb.NODE_KEY, "missingPlace")
                .setCounterSuffix(Vocabulary.OBSERVATION_ABOUT);
        checker.submitNodeCheck("missingPlace", cb);
      }

      assertTrue(batchInFlight.await(5, TimeUnit.SECONDS));
      releaseServer.countDown();
      checker.drainRemoteCalls();

      assertTrue("Expected at most 2 HTTP calls for 2 distinct DCIDs", httpCalls.get() <= 2);
      Debug.Log log = lw.getLog();
      assertEquals(
          100_000L,
          getCounterLong(
              log, Debug.Log.Level.LEVEL_WARNING, "Existence_MissingReference_Property"));
      assertEquals(
          50_000L,
          getCounterLong(
              log, Debug.Log.Level.LEVEL_ERROR, "Existence_MissingReference_observationAbout"));
      assertEquals(
          150_000L, getCounterLong(log, Debug.Log.Level.LEVEL_INFO, "Existence_NumChecks"));
      assertEquals(
          LogWrapper.MAX_MESSAGES_PER_COUNTER,
          countEntries(log, "Existence_MissingReference_Property"));
      assertEquals(
          LogWrapper.MAX_MESSAGES_PER_COUNTER,
          countEntries(log, "Existence_MissingReference_observationAbout"));

      // Submit 10,000 more checks after cache is populated -> zero extra HTTP calls.
      int callsBefore = httpCalls.get();
      for (int i = 0; i < 10_000; i++) {
        LogCb cb =
            new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "prop2.csv", i + 1)
                .setDetail(LogCb.PREF_KEY, "missingProp")
                .setCounterSuffix(Vocabulary.PROPERTY_TYPE);
        checker.submitNodeCheck("missingProp", cb);
      }
      checker.drainRemoteCalls();

      assertEquals(callsBefore, httpCalls.get());
      Debug.Log logAfter = lw.getLog();
      assertEquals(
          110_000L,
          getCounterLong(
              logAfter, Debug.Log.Level.LEVEL_WARNING, "Existence_MissingReference_Property"));
      assertEquals(
          LogWrapper.MAX_MESSAGES_PER_COUNTER,
          countEntries(logAfter, "Existence_MissingReference_Property"));
    }
  }

  @Test
  public void testLingerTimerFlushesPartialBatchWithoutDrain() throws Exception {
    CountDownLatch dispatched = new CountDownLatch(1);
    activeHandler =
        req -> {
          dispatched.countDown();
          return new ResponseSpec(200, buildV2NodeResponse(req, dcid -> List.of("Thing")));
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw, 1000, 4, 25L)) {
      checker.submitNodeCheck(
          "lingerNode1", new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "a.csv", 1));
      checker.submitNodeCheck(
          "lingerNode2", new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "a.csv", 2));
      assertTrue(
          "Linger timer should flush partial batch without drainRemoteCalls()",
          dispatched.await(3, TimeUnit.SECONDS));
      checker.drainRemoteCalls();
      assertTrue(checker.tryFastNodeHit("lingerNode1"));
      assertTrue(checker.tryFastNodeHit("lingerNode2"));
    }
  }

  @Test
  public void testPermanent4xxDoesNotTriggerPerSubjectCallStorm() throws Exception {
    for (int status : List.of(400, 401, 403)) {
      AtomicInteger httpCalls = new AtomicInteger(0);
      activeHandler =
          req -> {
            httpCalls.incrementAndGet();
            return new ResponseSpec(status, "{\"error\":\"unauthorized or bad request\"}");
          };

      LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
      try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw, 20, 4, 20L)) {
        for (int i = 0; i < 20; i++) {
          LogCb cb =
              new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "a.csv", i + 1)
                  .setDetail(LogCb.PREF_KEY, "node_" + i)
                  .setCounterSuffix(Vocabulary.PROPERTY_TYPE);
          checker.submitNodeCheck("node_" + i, cb);
        }
        checker.drainRemoteCalls();

        assertEquals("HTTP " + status + " must not fan out individual calls", 1, httpCalls.get());
        assertEquals(
            20L,
            getCounterLong(
                lw.getLog(), Debug.Log.Level.LEVEL_WARNING, "Existence_FailedDcCall_Property"));

        // Re-submitting failed DCIDs must hit STATE_FAILED cache with zero new HTTP calls.
        for (int rep = 0; rep < 5; rep++) {
          for (int i = 0; i < 20; i++) {
            LogCb cb =
                new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "a.csv", i + 1)
                    .setDetail(LogCb.PREF_KEY, "node_" + i)
                    .setCounterSuffix(Vocabulary.PROPERTY_TYPE);
            checker.submitNodeCheck("node_" + i, cb);
          }
        }
        checker.drainRemoteCalls();
        assertEquals(
            "Cached STATE_FAILED must suppress repeated HTTP calls for HTTP " + status,
            1,
            httpCalls.get());
        assertEquals(
            120L,
            getCounterLong(
                lw.getLog(), Debug.Log.Level.LEVEL_WARNING, "Existence_FailedDcCall_Property"));
      }
    }
  }

  @Test
  public void testTransient503RetryRecovery() throws Exception {
    AtomicInteger attempts = new AtomicInteger(0);
    activeHandler =
        req -> {
          if (attempts.incrementAndGet() <= 2) {
            return new ResponseSpec(503, "Service Unavailable");
          }
          return new ResponseSpec(
              200,
              buildV2NodeResponse(
                  req, dcid -> dcid.equals("missingOne") ? List.of() : List.of("Thing")));
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw, 5, 4, 20L)) {
      for (int i = 0; i < 4; i++) {
        checker.submitNodeCheck(
            "good_" + i, new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "a.csv", i + 1));
      }
      checker.submitNodeCheck(
          "missingOne", new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "a.csv", 5));
      checker.drainRemoteCalls();

      assertEquals(3, attempts.get());
      assertEquals(
          0L, getCounterLong(lw.getLog(), Debug.Log.Level.LEVEL_WARNING, "Existence_FailedDcCall"));
      assertEquals(
          1L,
          getCounterLong(lw.getLog(), Debug.Log.Level.LEVEL_WARNING, "Existence_MissingReference"));
      assertTrue(checker.tryFastNodeHit("good_0"));
    }
  }

  @Test
  public void testBoundedFallbackOn500IsolatesPoisonDcidAndCircuitBreaks() throws Exception {
    // Part 1: One poison DCID causes 500 on batch, individual calls recover the 4 good ones.
    AtomicInteger calls = new AtomicInteger(0);
    activeHandler =
        req -> {
          calls.incrementAndGet();
          if (req.contains("poison_dcid")) {
            return new ResponseSpec(500, "Internal Server Error");
          }
          return new ResponseSpec(200, buildV2NodeResponse(req, dcid -> List.of("Thing")));
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw, 5, 4, 20L)) {
      for (String dcid : List.of("g1", "g2", "poison_dcid", "g3", "g4")) {
        checker.submitNodeCheck(dcid, new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "f.csv", 1));
      }
      checker.drainRemoteCalls();

      assertTrue(checker.tryFastNodeHit("g1"));
      assertTrue(checker.tryFastNodeHit("g4"));
      assertEquals(
          1L, getCounterLong(lw.getLog(), Debug.Log.Level.LEVEL_WARNING, "Existence_FailedDcCall"));

      // Re-submitting poison_dcid hits STATE_FAILED cache without another HTTP call.
      int callsBefore = calls.get();
      checker.submitNodeCheck(
          "poison_dcid", new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "f.csv", 2));
      checker.drainRemoteCalls();
      assertEquals(callsBefore, calls.get());
      assertEquals(
          2L, getCounterLong(lw.getLog(), Debug.Log.Level.LEVEL_WARNING, "Existence_FailedDcCall"));
    }

    // Part 2: Persistent 500 across all 10 subjects triggers circuit breaker after 3 individual
    // failures (1 batch + 3 individual logical calls = 4 DC calls, not 11).
    activeHandler = req -> new ResponseSpec(500, "Persistent 500");
    LogWrapper lw2 = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw2, 10, 4, 20L)) {
      for (int i = 0; i < 10; i++) {
        checker.submitNodeCheck(
            "s_" + i, new LogCb(lw2, Debug.Log.Level.LEVEL_WARNING, "f.csv", 1));
      }
      checker.drainRemoteCalls();

      assertEquals(
          4L, getCounterLong(lw2.getLog(), Debug.Log.Level.LEVEL_INFO, "Existence_NumDcCalls"));
      assertEquals(
          10L,
          getCounterLong(lw2.getLog(), Debug.Log.Level.LEVEL_WARNING, "Existence_FailedDcCall"));
    }
  }

  @Test
  public void testTimeoutPropagatesIoExceptionOnDrain() throws Exception {
    System.setProperty(ApiHelper.API_TIMEOUT_SEC_PROP, "1");
    CountDownLatch serverRelease = new CountDownLatch(1);
    activeHandler =
        req -> {
          serverRelease.await(10, TimeUnit.SECONDS);
          return new ResponseSpec(200, "{\"data\":{}}");
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw, 10, 2, 10L)) {
      checker.submitNodeCheck(
          "slowNode", new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "slow.csv", 1));
      try {
        checker.drainRemoteCalls();
        fail("Expected HttpTimeoutException / IOException on drainRemoteCalls()");
      } catch (IOException expected) {
        assertTrue(
            "Expected timeout IOException, got " + expected,
            expected instanceof HttpTimeoutException || expected.getMessage() != null);
      }
    } finally {
      serverRelease.countDown();
    }
  }

  @Test
  public void testMultipleDrainsAndTriplesLifecycle() throws Exception {
    Set<String> validNodes = Set.of("gender", "Count_Person");
    Map<String, List<String>> domainIncludes = Map.of("gender", List.of("Person", "Thing"));
    activeHandler =
        req -> {
          JsonObject json = GSON.fromJson(req, JsonObject.class);
          String prop = json.get("property").getAsString();
          if (prop.equals("->typeOf")) {
            return new ResponseSpec(
                200,
                buildV2NodeResponse(
                    req, dcid -> validNodes.contains(dcid) ? List.of("Property") : List.of()));
          }
          return new ResponseSpec(
              200, buildV2NodeResponse(req, dcid -> domainIncludes.getOrDefault(dcid, List.of())));
        };

    LogWrapper lw = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, lw, 50, 4, 20L)) {
      // Phase 1 (instance MCF checkNodes)
      checker.submitNodeCheck(
          "gender", new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "inst.mcf", 1));
      checker.submitTripleCheck(
          "gender",
          Vocabulary.DOMAIN_INCLUDES,
          "Person",
          new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "inst.mcf", 2));
      checker.submitTripleCheck(
          "gender",
          Vocabulary.DOMAIN_INCLUDES,
          "NotADomain",
          new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "inst.mcf", 3));
      checker.drainRemoteCalls();

      assertTrue(checker.tryFastNodeHit("gender"));
      assertTrue(checker.tryFastTripleHit("gender", Vocabulary.DOMAIN_INCLUDES, "Person"));
      // Returned arc "Thing" was also cached as existing!
      assertTrue(checker.tryFastTripleHit("gender", Vocabulary.DOMAIN_INCLUDES, "Thing"));
      assertEquals(
          1L,
          getCounterLong(lw.getLog(), Debug.Log.Level.LEVEL_WARNING, "Existence_MissingTriple"));

      // Phase 2 (CSV tables check after first drain!)
      checker.submitNodeCheck(
          "Count_Person", new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "data.csv", 10));
      checker.submitNodeCheck(
          "Nope_SV", new LogCb(lw, Debug.Log.Level.LEVEL_WARNING, "data.csv", 11));
      checker.drainRemoteCalls();

      assertTrue(checker.tryFastNodeHit("Count_Person"));
      assertEquals(
          1L,
          getCounterLong(lw.getLog(), Debug.Log.Level.LEVEL_WARNING, "Existence_MissingReference"));
    }
  }

  @Test
  public void testChunkLogUnwrapsToGlobalLogWithoutRaceOrDoubleCount() throws Exception {
    CountDownLatch allowResponse = new CountDownLatch(1);
    AtomicInteger apiCalls = new AtomicInteger(0);
    activeHandler =
        req -> {
          apiCalls.incrementAndGet();
          allowResponse.await(10, TimeUnit.SECONDS);
          return new ResponseSpec(200, buildV2NodeResponse(req, dcid -> List.of()));
        };

    LogWrapper mainLog = new LogWrapper(Debug.Log.newBuilder(), Path.of("InMemory"));
    int numThreads = 8;
    int chunksPerThread = 20;
    int expectedTotal = numThreads * chunksPerThread;

    try (ExistenceChecker checker = new ExistenceChecker(httpClient, false, mainLog, 50, 4, 20L)) {
      ExecutorService pool = Executors.newFixedThreadPool(numThreads);
      List<Future<?>> futures = new ArrayList<>();
      for (int t = 0; t < numThreads; t++) {
        final int tid = t;
        futures.add(
            pool.submit(
                () -> {
                  for (int c = 0; c < chunksPerThread; c++) {
                    ChunkLog chunkLog = mainLog.newChunkLog();
                    LogCb cb =
                        new LogCb(chunkLog, Debug.Log.Level.LEVEL_ERROR, "t" + tid + ".csv", c + 1L)
                            .setDetail(LogCb.PREF_KEY, Vocabulary.OBSERVATION_ABOUT)
                            .setDetail(LogCb.NODE_KEY, "missing_shared_place")
                            .setCounterSuffix(Vocabulary.OBSERVATION_ABOUT);
                    checker.submitNodeCheck("missing_shared_place", cb);
                    // Merge chunkLog BEFORE the async HTTP call completes to simulate workers
                    // committing chunks while existence batches are still in flight.
                    synchronized (mainLog) {
                      mainLog.mergeChunk(chunkLog);
                    }
                  }
                  return null;
                }));
      }
      for (Future<?> f : futures) {
        f.get(15, TimeUnit.SECONDS);
      }
      pool.shutdownNow();

      allowResponse.countDown();
      checker.drainRemoteCalls();

      Debug.Log log = mainLog.getLog();
      assertEquals(1, apiCalls.get());
      assertEquals(
          expectedTotal,
          getCounterLong(
              log, Debug.Log.Level.LEVEL_ERROR, "Existence_MissingReference_observationAbout"));
      assertEquals(
          LogWrapper.MAX_MESSAGES_PER_COUNTER,
          countEntries(log, "Existence_MissingReference_observationAbout"));
      assertEquals(
          expectedTotal, getCounterLong(log, Debug.Log.Level.LEVEL_INFO, "Existence_NumChecks"));
    }
  }

  private static long getCounterLong(Debug.Log log, Debug.Log.Level level, String counter) {
    Debug.Log.CounterSet cs = log.getLevelSummaryMap().get(level.name());
    if (cs == null) {
      return 0L;
    }
    return cs.getCountersMap().getOrDefault(counter, 0L);
  }

  private static long countEntries(Debug.Log log, String counterKey) {
    return log.getEntriesList().stream().filter(e -> e.getCounterKey().equals(counterKey)).count();
  }
}
