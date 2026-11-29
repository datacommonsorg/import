package org.datacommons.util;

import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.net.http.HttpClient;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.util.Strings;
import org.datacommons.proto.Debug;
import org.datacommons.proto.LogLocation;
import org.datacommons.proto.Mcf;

// Checks existence of schema, place, and other referenced nodes or (select types of) triples in
// the KG or local graph.
//
// Users submit checks via tryFastNodeHit/tryFastTripleHit (zero-allocation lock-free fast path)
// and submitNodeCheck/submitTripleCheck along with a LogCb. Cache misses are deduplicated per
// (predicate, subject) with compact pending records (no LogCb or protobuf node retention) and
// dispatched asynchronously in concurrent batches to the Data Commons API. Callers issue
// drainRemoteCalls() at barriers to flush pending batches, await in-flight requests, and flush
// aggregated counters into logCtx.
//
// This class is thread-safe.
public class ExistenceChecker implements AutoCloseable {
  private static final Logger logger = LogManager.getLogger(ExistenceChecker.class);

  // For now we only need checks for certain Property/Class props.
  private static final Set<String> SCHEMA_PROPERTIES =
      Set.of(Vocabulary.DOMAIN_INCLUDES, Vocabulary.RANGE_INCLUDES, Vocabulary.SUB_CLASS_OF);

  // Types of the nodes that McfMutator generates from complex values.
  private static final Set<String> COMPLEX_VALUE_TYPES =
      Set.of(
          Vocabulary.QUANTITY_TYPE,
          Vocabulary.QUANTITY_RANGE_TYPE,
          Vocabulary.GEO_COORDINATES_TYPE);

  private static final Byte STATE_EXISTS = (byte) 1;
  private static final Byte STATE_MISSING = (byte) 2;
  private static final Byte STATE_FAILED = (byte) 3;

  private static final String COUNTER_NUM_CHECKS = "Existence_NumChecks";
  private static final String COUNTER_NUM_DC_CALLS = "Existence_NumDcCalls";
  private static final String COUNTER_MISSING_REF = "Existence_MissingReference";
  private static final String COUNTER_MISSING_TRIPLE = "Existence_MissingTriple";
  private static final String COUNTER_FAILED_DC_CALL = "Existence_FailedDcCall";

  private static final String MSG_MISSING_REF = "Failed reference existence check";
  private static final String MSG_MISSING_TRIPLE = "Failed triple existence check";
  private static final String MSG_FAILED_DC_CALL = "Failed DC Call";

  private static final long DEFAULT_LINGER_MILLIS = 50L;
  private static final long EXECUTOR_KEEP_ALIVE_SECONDS = 15L;
  private static final int MAX_CONSECUTIVE_INDIVIDUAL_FAILURES = 3;

  // Batching thresholds. Allow tests to set these.
  public static int DC_CALL_BATCH_LIMIT = 1000;
  public static int MAX_PENDING_CALLS = 100000;

  // Optional MethodHandle to LogWrapper.incrementCounterBy(Level, String, long) when available.
  private static final MethodHandle LOG_INCREMENT_COUNTER_LONG = findIncrementCounterLongHandle();

  private final HttpClient httpClient;
  private final boolean verbose;
  private final LogWrapper logCtx;

  // Per-instance overrides for testing (<= 0 uses DC_CALL_BATCH_LIMIT).
  private final int batchLimitOverride;
  private final int apiConcurrency;
  private final long lingerMillis;
  private final Semaphore inFlightPermits;

  // Lock-free cache combining local KG data and prior remote check outcomes.
  // Node key is the DCID; triple key is "s,p,o".
  private final ConcurrentHashMap<String, Byte> existenceCache = new ConcurrentHashMap<>();

  // Per-predicate pending/in-flight subject trackers.
  private final ConcurrentHashMap<String, PredicateTracker> trackers = new ConcurrentHashMap<>();

  // Lock-free check counter flushed into logCtx on batch completion / drainRemoteCalls().
  private final LongAdder numChecks = new LongAdder();
  private final Object counterFlushLock = new Object();
  private long flushedNumChecks = 0L;

  // Tracks how many exemplar entries have already been emitted to this.logCtx per
  // (level, fullCounter) so repeated known-missing hits can skip formatting once saturated.
  private final ConcurrentHashMap<String, AtomicInteger> loggedExemplarCounts =
      new ConcurrentHashMap<>();

  // In-flight async batch tracking and fatal error propagation.
  private final AtomicInteger inFlightBatches = new AtomicInteger(0);
  private final Object drainMonitor = new Object();
  private final AtomicReference<Throwable> fatalError = new AtomicReference<>(null);
  private final AtomicBoolean closed = new AtomicBoolean(false);

  // Lazily initialized daemon pools (auto-timeout idle threads so multiple drains work cleanly
  // without leaking threads).
  private final Object executorInitLock = new Object();
  private volatile ThreadPoolExecutor httpExecutor;
  private volatile ScheduledThreadPoolExecutor lingerScheduler;
  private final AtomicBoolean lingerScheduled = new AtomicBoolean(false);
  private final AtomicInteger threadIdSeq = new AtomicInteger(1);

  public ExistenceChecker(HttpClient httpClient, boolean verbose, LogWrapper logCtx) {
    this(
        httpClient,
        verbose,
        logCtx,
        /* batchLimitOverride= */ -1,
        ApiHelper.getConfiguredApiConcurrency(),
        DEFAULT_LINGER_MILLIS);
  }

  ExistenceChecker(
      HttpClient httpClient,
      boolean verbose,
      LogWrapper logCtx,
      int batchLimitOverride,
      int apiConcurrency,
      long lingerMillis) {
    this.httpClient = httpClient;
    this.verbose = verbose;
    this.logCtx = logCtx;
    this.batchLimitOverride = batchLimitOverride;
    this.apiConcurrency = Math.max(1, apiConcurrency);
    this.lingerMillis = Math.max(0L, lingerMillis);
    int maxInFlightBatches = Math.max(4, 4 * this.apiConcurrency);
    this.inFlightPermits = new Semaphore(maxInFlightBatches);
  }

  /**
   * Lock-free cache hit check for a node DCID. If {@code dcid} is already known to exist,
   * increments {@code Existence_NumChecks} once and returns {@code true} with zero locks and zero
   * allocations. Otherwise returns {@code false} without incrementing so the caller can construct a
   * {@link LogCb} and call {@link #submitNodeCheck(String, LogCb)}.
   */
  public boolean tryFastNodeHit(String dcid) {
    if (dcid == null || dcid.isEmpty()) {
      return false;
    }
    if (STATE_EXISTS.equals(existenceCache.get(dcid))) {
      numChecks.increment();
      return true;
    }
    return false;
  }

  /**
   * Lock-free cache hit check for a triple. If the triple is skipped by domain-check rules (e.g.,
   * schema-less properties containing "/" or {@code "count"}), returns {@code true} without
   * incrementing {@code Existence_NumChecks} (matching {@link #submitTripleCheck}). If already
   * known to exist, increments {@code Existence_NumChecks} once and returns {@code true}. Otherwise
   * returns {@code false} without incrementing.
   */
  public boolean tryFastTripleHit(String subject, String predicate, String object) {
    if (isSkippedTriple(subject, predicate)) {
      return true;
    }
    if (subject == null || subject.isEmpty()) {
      return false;
    }
    String safeObj = object == null ? "" : object;
    String key = makeKey(subject, predicate, safeObj);
    if (STATE_EXISTS.equals(existenceCache.get(key))) {
      numChecks.increment();
      return true;
    }
    return false;
  }

  public void submitNodeCheck(String node, LogCb logCb) throws IOException, InterruptedException {
    numChecks.increment();
    if (checkLocal(node, Vocabulary.TYPE_OF, "", logCb)) {
      return;
    }
    assert !node.isEmpty();
    submitRemoteCheck(node, Vocabulary.TYPE_OF, "", logCb);
  }

  public void submitTripleCheck(String sub, String pred, String obj, LogCb logCb)
      throws IOException, InterruptedException {
    if (isSkippedTriple(sub, pred)) {
      // Don't bother with domain checks for schema-less properties.
      // Measured property 'count' is an aggregate that is not a property of an instance, but
      // of a set.
      return;
    }
    numChecks.increment();
    String safeObj = obj == null ? "" : obj;
    if (checkLocal(sub, pred, safeObj, logCb)) {
      return;
    }
    assert !sub.isEmpty();
    submitRemoteCheck(sub, pred, safeObj, logCb);
  }

  public void addLocalGraph(Mcf.McfGraph graph) {
    for (Map.Entry<String, Mcf.McfGraph.PropertyValues> node : graph.getNodesMap().entrySet()) {
      // Skip doing anything with StatVarObs.
      String typeOf = McfUtil.getPropVal(node.getValue(), Vocabulary.TYPE_OF);
      if (typeOf.equals(Vocabulary.STAT_VAR_OBSERVATION_TYPE)
          || typeOf.equals(Vocabulary.LEGACY_OBSERVATION_TYPE_SUFFIX)) {
        continue;
      }

      String dcid = McfUtil.getPropVal(node.getValue(), Vocabulary.DCID);
      if (dcid.isEmpty()) {
        continue;
      }

      existenceCache.put(dcid, STATE_EXISTS);

      if (!typeOf.equals(Vocabulary.CLASS_TYPE) && !typeOf.equals(Vocabulary.PROPERTY_TYPE)) {
        continue;
      }
      for (Map.Entry<String, Mcf.McfGraph.Values> pv : node.getValue().getPvsMap().entrySet()) {
        if (SCHEMA_PROPERTIES.contains(pv.getKey())) {
          for (Mcf.McfGraph.TypedValue tv : pv.getValue().getTypedValuesList()) {
            String key = makeKey(dcid, pv.getKey(), tv.getValue());
            existenceCache.put(key, STATE_EXISTS);
          }
        }
      }
    }
  }

  // Registers the nodes that McfMutator generated from complex values (Quantity, QuantityRange
  // and GeoCoordinates, e.g., "[SquareKilometer 100]" or "[LatLong 12 34]") as existing locally.
  //
  // These nodes are emitted alongside the graph that references them, so references to them
  // must not be checked against the KG. McfMutator keys such a node by its DCID, which
  // distinguishes it from other nodes in the graph (e.g., TMCF entities keyed "E:...").
  public void addComplexValueNodes(Mcf.McfGraph graph) {
    if (graph.getNodesCount() == 0) {
      return;
    }
    for (Map.Entry<String, Mcf.McfGraph.PropertyValues> node : graph.getNodesMap().entrySet()) {
      Mcf.McfGraph.PropertyValues pv = node.getValue();
      // Fast exit: normal CSV SVObs nodes before resolution do not carry a dcid property.
      Mcf.McfGraph.Values dcidVals = pv.getPvsOrDefault(Vocabulary.DCID, null);
      if (dcidVals == null || dcidVals.getTypedValuesCount() == 0) {
        continue;
      }
      String typeOf = McfUtil.getPropVal(pv, Vocabulary.TYPE_OF);
      if (!COMPLEX_VALUE_TYPES.contains(typeOf)) {
        continue;
      }
      String dcid = McfUtil.stripNamespace(dcidVals.getTypedValues(0).getValue());
      if (dcid.isEmpty() || !dcid.equals(node.getKey())) {
        continue;
      }
      existenceCache.put(dcid, STATE_EXISTS);
    }
  }

  /** Flushes any accumulated {@code Existence_NumChecks} delta into {@code logCtx}. */
  public void flushCounters() {
    synchronized (counterFlushLock) {
      long current = numChecks.sum();
      long delta = current - flushedNumChecks;
      if (delta > 0L) {
        flushedNumChecks = current;
        flushLongCounter(logCtx, Debug.Log.Level.LEVEL_INFO, COUNTER_NUM_CHECKS, delta);
      }
    }
  }

  public void drainRemoteCalls() throws IOException, InterruptedException {
    while (true) {
      int limit = effectiveBatchLimit();
      for (PredicateTracker tracker : trackers.values()) {
        List<String> pending = tracker.drainAllQueued();
        if (pending == null || pending.isEmpty()) {
          continue;
        }
        if (verbose) {
          logger.info("Draining {} dcids for predicate {}", pending.size(), tracker.predicate);
        }
        for (int i = 0; i < pending.size(); i += limit) {
          List<String> slice =
              (i == 0 && pending.size() <= limit)
                  ? pending
                  : new ArrayList<>(pending.subList(i, Math.min(i + limit, pending.size())));
          if (limit <= 1) {
            executeBatchInline(tracker, slice);
          } else {
            dispatchBatchAsync(tracker, slice);
          }
        }
      }

      awaitInFlightBatches();

      if (!hasQueuedSubjects() && inFlightBatches.get() == 0) {
        break;
      }
    }

    flushCounters();
    rethrowFatalErrorIfAny();
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    flushCounters();
    ScheduledThreadPoolExecutor scheduler = lingerScheduler;
    if (scheduler != null) {
      scheduler.shutdownNow();
    }
    ThreadPoolExecutor executor = httpExecutor;
    if (executor != null) {
      executor.shutdown();
    }
  }

  static boolean isCompactLogExtractionActive() {
    return LogCbExtractor.isAvailable();
  }

  /**
   * Adds a {@code long} counter delta into {@code targetLog} without int32 overflow. Uses {@code
   * LogWrapper.incrementCounterBy(Level, String, long)} when available, otherwise flushes in {@link
   * Integer#MAX_VALUE} chunks for INFO/WARNING or saturated {@code addEntry} increments.
   */
  static void flushLongCounter(
      LogWrapper targetLog, Debug.Log.Level level, String counter, long delta) {
    if (targetLog == null || delta <= 0L) {
      return;
    }
    if (LOG_INCREMENT_COUNTER_LONG != null) {
      try {
        LOG_INCREMENT_COUNTER_LONG.invokeExact(targetLog, level, counter, delta);
        return;
      } catch (Throwable t) {
        logger.warn("Falling back from long counter MethodHandle for {}", counter, t);
      }
    }
    if (level == Debug.Log.Level.LEVEL_INFO) {
      long remaining = delta;
      while (remaining > 0L) {
        int chunk = (int) Math.min(remaining, Integer.MAX_VALUE);
        targetLog.incrementInfoCounterBy(counter, chunk);
        remaining -= chunk;
      }
    } else if (level == Debug.Log.Level.LEVEL_WARNING) {
      long remaining = delta;
      while (remaining > 0L) {
        int chunk = (int) Math.min(remaining, Integer.MAX_VALUE);
        targetLog.incrementWarningCounterBy(counter, chunk);
        remaining -= chunk;
      }
    } else {
      for (long i = 0L; i < delta; i++) {
        targetLog.addEntry(level, counter, "", "", -1L);
      }
    }
  }

  private int effectiveBatchLimit() {
    if (batchLimitOverride > 0) {
      return batchLimitOverride;
    }
    return Math.max(1, DC_CALL_BATCH_LIMIT);
  }

  private static boolean isSkippedTriple(String sub, String pred) {
    return Vocabulary.DOMAIN_INCLUDES.equals(pred)
        && sub != null
        && (sub.contains("/") || sub.equals("count"));
  }

  // Returns true if we completed the check locally from cache.
  private boolean checkLocal(String sub, String pred, String obj, LogCb logCb) {
    String key = makeKey(sub, pred, obj);
    Byte state = existenceCache.get(key);
    if (state == null) {
      return false;
    }
    if (STATE_EXISTS.equals(state)) {
      return true;
    }
    if (STATE_MISSING.equals(state)) {
      logMissingImmediate(logCb, obj);
      return true;
    }
    // STATE_FAILED
    logImmediate(logCb, COUNTER_FAILED_DC_CALL, MSG_FAILED_DC_CALL);
    return true;
  }

  private void submitRemoteCheck(String sub, String pred, String obj, LogCb logCb)
      throws IOException, InterruptedException {
    PredicateTracker tracker = trackers.get(pred);
    if (tracker == null) {
      tracker = trackers.computeIfAbsent(pred, PredicateTracker::new);
    }

    // Fast path: subject is already queued or in-flight for this predicate.
    SubjectEntry existing = tracker.activeSubjects.get(sub);
    if (existing != null) {
      if (attachToExisting(existing, pred, sub, obj, logCb)) {
        return;
      }
      // Subject just resolved concurrently; logFromResolvedEntry already handled it.
      return;
    }

    // Re-check existenceCache to avoid a redundant RPC if the subject finished between the
    // initial checkLocal() and activeSubjects.get(sub).
    if (checkLocal(sub, pred, obj, logCb)) {
      return;
    }

    // Likely first occurrence of this subject: build and populate SubjectEntry before publishing.
    SubjectEntry candidate = new SubjectEntry();
    candidate.addPending(obj, logCb);

    SubjectEntry raced = tracker.activeSubjects.putIfAbsent(sub, candidate);
    if (raced != null) {
      attachToExisting(raced, pred, sub, obj, logCb);
      return;
    }

    // We won registration of this subject; enqueue it for batch dispatch.
    enqueueSubject(tracker, sub);
  }

  // Attaches logCb to an existing SubjectEntry if still unresolved; otherwise handles the check
  // immediately using the resolved outcome. Always completes handling of this check.
  private boolean attachToExisting(
      SubjectEntry entry, String pred, String sub, String obj, LogCb logCb) {
    boolean resolvedFailed = false;
    List<V2NodeResponse.NodeInfo> resolvedArcs = null;
    synchronized (entry) {
      if (!entry.resolved) {
        entry.addPending(obj, logCb);
        return true;
      }
      resolvedFailed = entry.failed;
      resolvedArcs = entry.resolvedArcs;
    }

    String key = makeKey(sub, pred, obj);
    if (fatalError.get() != null || STATE_EXISTS.equals(existenceCache.get(key))) {
      return false;
    }
    if (resolvedFailed) {
      existenceCache.putIfAbsent(key, STATE_FAILED);
      logImmediate(logCb, COUNTER_FAILED_DC_CALL, MSG_FAILED_DC_CALL);
    } else {
      boolean exists = obj.isEmpty() ? hasAnyArc(resolvedArcs) : hasMatchingArc(obj, resolvedArcs);
      updateCacheAfterApi(key, exists);
      if (!exists && !STATE_EXISTS.equals(existenceCache.get(key))) {
        logMissingImmediate(logCb, obj);
      }
    }
    return false;
  }

  private void enqueueSubject(PredicateTracker tracker, String sub)
      throws IOException, InterruptedException {
    List<String> batchToDispatch = null;
    int limit = effectiveBatchLimit();
    boolean shouldScheduleLinger = false;

    synchronized (tracker.queueLock) {
      if (tracker.queuedSubjects.isEmpty()) {
        tracker.firstQueuedNanos = System.nanoTime();
        shouldScheduleLinger = (limit > 1 && lingerMillis > 0L);
      }
      tracker.queuedSubjects.add(sub);
      if (tracker.queuedSubjects.size() >= limit) {
        batchToDispatch = tracker.queuedSubjects;
        tracker.queuedSubjects = new ArrayList<>();
        tracker.firstQueuedNanos = 0L;
        shouldScheduleLinger = false;
      }
    }

    if (batchToDispatch != null) {
      if (verbose) {
        logger.info(
            "Draining due to batching limit with {} dcids for predicate {}",
            batchToDispatch.size(),
            tracker.predicate);
      }
      if (limit <= 1) {
        executeBatchInline(tracker, batchToDispatch);
      } else {
        dispatchBatchAsync(tracker, batchToDispatch);
      }
    } else if (shouldScheduleLinger) {
      scheduleLingerFlush(lingerMillis);
    }
  }

  private void executeBatchInline(PredicateTracker tracker, List<String> subs)
      throws IOException, InterruptedException {
    inFlightBatches.incrementAndGet();
    try {
      executeBatch(tracker, subs);
    } finally {
      if (inFlightBatches.decrementAndGet() == 0) {
        synchronized (drainMonitor) {
          drainMonitor.notifyAll();
        }
      }
    }
    rethrowFatalErrorIfAny();
  }

  private void dispatchBatchAsync(PredicateTracker tracker, List<String> subs)
      throws InterruptedException {
    try {
      inFlightPermits.acquire();
    } catch (InterruptedException e) {
      tracker.requeueSubjects(subs);
      throw e;
    }
    submitWithAcquiredPermit(tracker, subs);
  }

  private void submitWithAcquiredPermit(PredicateTracker tracker, List<String> subs) {
    inFlightBatches.incrementAndGet();
    try {
      getOrCreateHttpExecutor()
          .execute(
              () -> {
                try {
                  executeBatch(tracker, subs);
                } finally {
                  inFlightPermits.release();
                  if (inFlightBatches.decrementAndGet() == 0) {
                    synchronized (drainMonitor) {
                      drainMonitor.notifyAll();
                    }
                  }
                }
              });
    } catch (RuntimeException | Error e) {
      inFlightPermits.release();
      cleanupOnFatalError(tracker, subs);
      if (inFlightBatches.decrementAndGet() == 0) {
        synchronized (drainMonitor) {
          drainMonitor.notifyAll();
        }
      }
      throw e;
    }
  }

  private void scheduleLingerFlush(long delayMillis) {
    if (closed.get() || delayMillis <= 0L) {
      return;
    }
    if (!lingerScheduled.compareAndSet(false, true)) {
      return;
    }
    try {
      getOrCreateLingerScheduler()
          .schedule(this::runLingerFlush, delayMillis, TimeUnit.MILLISECONDS);
    } catch (RuntimeException e) {
      lingerScheduled.set(false);
    }
  }

  private void runLingerFlush() {
    lingerScheduled.set(false);
    if (closed.get()) {
      return;
    }
    int limit = effectiveBatchLimit();
    if (limit <= 1) {
      return;
    }
    long now = System.nanoTime();
    long lingerNanos = TimeUnit.MILLISECONDS.toNanos(lingerMillis);
    long minRemainingMillis = Long.MAX_VALUE;

    for (PredicateTracker tracker : trackers.values()) {
      long remainingNanos = tracker.remainingLingerNanos(now, lingerNanos);
      if (remainingNanos < 0L) {
        continue; // empty
      }
      if (remainingNanos > 0L) {
        long remMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
        if (remMs < minRemainingMillis) {
          minRemainingMillis = remMs;
        }
        continue;
      }
      // Linger window elapsed: try to acquire permit non-blockingly so timer never blocks.
      if (!inFlightPermits.tryAcquire()) {
        minRemainingMillis = Math.min(minRemainingMillis, lingerMillis);
        continue;
      }
      List<String> batch = tracker.drainUpTo(limit);
      if (batch == null || batch.isEmpty()) {
        inFlightPermits.release();
        continue;
      }
      submitWithAcquiredPermit(tracker, batch);
      if (!tracker.isQueueEmpty()) {
        minRemainingMillis = Math.min(minRemainingMillis, lingerMillis);
      }
    }

    if (minRemainingMillis < Long.MAX_VALUE && !closed.get()) {
      scheduleLingerFlush(minRemainingMillis);
    }
  }

  private void executeBatch(PredicateTracker tracker, List<String> subs) {
    if (subs.isEmpty()) {
      return;
    }
    if (fatalError.get() != null) {
      markBatchFailed(tracker, subs);
      return;
    }

    logCtx.incrementInfoCounterBy(COUNTER_NUM_DC_CALLS, 1);
    try {
      ApiHelper.FetchResult result =
          ApiHelper.fetchPropertyValuesDetailed(httpClient, subs, tracker.predicate);

      if (result.isSuccess()) {
        applyBatchSuccess(tracker, subs, result.propertyValuesByNode);
        return;
      }

      if (verbose) {
        logger.info(
            "DC call failed (kind={}, status={}) for - {}, {}",
            result.failureKind,
            result.httpStatus,
            Strings.join(subs, ','),
            tracker.predicate);
      }

      // Never fan out 1000x1 individual calls on permanent client/auth errors (400/401/403/404)
      // or server overload/rate-limit errors (408/429/502/503/504) that already exhausted retries.
      if (subs.size() == 1 || !shouldAttemptIndividualFallback(result)) {
        markBatchFailed(tracker, subs);
        return;
      }

      logger.warn(
          "Batch DC call failed ({}, HTTP {}). Issuing bounded individual calls.",
          result.failureKind,
          result.httpStatus);
      executeIndividualFallback(tracker, subs);
    } catch (IOException | InterruptedException | RuntimeException | Error t) {
      fatalError.compareAndSet(null, t);
      cleanupOnFatalError(tracker, subs);
      if (t instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
    } finally {
      flushCounters();
    }
  }

  private static boolean shouldAttemptIndividualFallback(ApiHelper.FetchResult result) {
    if (result.failureKind == ApiHelper.FetchFailureKind.PERMANENT_CLIENT_ERROR) {
      return false;
    }
    if (result.failureKind == ApiHelper.FetchFailureKind.MALFORMED_RESPONSE) {
      return true;
    }
    // For HTTP 500, an isolated malformed DCID might cause a batch error; for 408/429/502/503/504
    // the service is overloaded/unavailable and individual calls only worsen the storm.
    return result.httpStatus == 500;
  }

  private void executeIndividualFallback(PredicateTracker tracker, List<String> subs)
      throws IOException, InterruptedException {
    int consecutiveFailures = 0;
    for (int i = 0; i < subs.size(); i++) {
      String sub = subs.get(i);
      if (fatalError.get() != null) {
        markBatchFailed(tracker, subs.subList(i, subs.size()));
        return;
      }

      logCtx.incrementInfoCounterBy(COUNTER_NUM_DC_CALLS, 1);
      ApiHelper.FetchResult singleResult =
          ApiHelper.fetchPropertyValuesDetailed(httpClient, List.of(sub), tracker.predicate);

      if (singleResult.isSuccess()) {
        consecutiveFailures = 0;
        applyBatchSuccess(tracker, List.of(sub), singleResult.propertyValuesByNode);
        continue;
      }

      markBatchFailed(tracker, List.of(sub));
      if (singleResult.failureKind == ApiHelper.FetchFailureKind.PERMANENT_CLIENT_ERROR) {
        if (i + 1 < subs.size()) {
          markBatchFailed(tracker, subs.subList(i + 1, subs.size()));
        }
        return;
      }

      consecutiveFailures++;
      if (consecutiveFailures >= MAX_CONSECUTIVE_INDIVIDUAL_FAILURES) {
        logger.warn(
            "Aborting individual existence fallback after {} consecutive failures; marking"
                + " remaining {} subjects failed.",
            consecutiveFailures,
            subs.size() - i - 1);
        if (i + 1 < subs.size()) {
          markBatchFailed(tracker, subs.subList(i + 1, subs.size()));
        }
        return;
      }
    }
  }

  private void applyBatchSuccess(
      PredicateTracker tracker,
      List<String> subs,
      Map<String, List<V2NodeResponse.NodeInfo>> propertyValuesByNode) {
    String pred = tracker.predicate;
    for (String sub : subs) {
      SubjectEntry entry = tracker.activeSubjects.get(sub);
      List<V2NodeResponse.NodeInfo> arcs =
          propertyValuesByNode == null ? null : propertyValuesByNode.get(sub);
      if (entry == null) {
        // Still populate cache for node check if typeOf.
        if (Vocabulary.TYPE_OF.equals(pred)) {
          updateCacheAfterApi(sub, hasAnyArc(arcs));
        }
        continue;
      }

      ObjPending emptyPending;
      Map<String, ObjPending> triplePending;
      synchronized (entry) {
        entry.resolved = true;
        entry.failed = false;
        entry.resolvedArcs = arcs;
        emptyPending = entry.emptyObjPending;
        triplePending = entry.tripleObjPending;
        entry.emptyObjPending = null;
        entry.tripleObjPending = null;
      }

      // Populate cache BEFORE removing from activeSubjects so concurrent readers never miss both.
      boolean emptyExists = false;
      if (emptyPending != null) {
        emptyExists = hasAnyArc(arcs);
        updateCacheAfterApi(sub, emptyExists);
      }
      if (triplePending != null) {
        for (String obj : triplePending.keySet()) {
          String key = makeKey(sub, pred, obj);
          updateCacheAfterApi(key, hasMatchingArc(obj, arcs));
        }
      }
      // Also cache any returned schema triple objects as existing for non-typeOf predicates.
      if (arcs != null && !arcs.isEmpty() && !Vocabulary.TYPE_OF.equals(pred)) {
        for (V2NodeResponse.NodeInfo info : arcs) {
          if (info.dcid != null && !info.dcid.isEmpty()) {
            existenceCache.put(makeKey(sub, pred, info.dcid), STATE_EXISTS);
          }
        }
      }

      tracker.activeSubjects.remove(sub, entry);

      // Emit deferred notifications for missing results.
      if (emptyPending != null && !emptyExists && !STATE_EXISTS.equals(existenceCache.get(sub))) {
        if (verbose) {
          logger.info("Missing node in DC {}", sub);
        }
        flushObjPending(emptyPending, COUNTER_MISSING_REF, MSG_MISSING_REF);
      }
      if (triplePending != null) {
        for (Map.Entry<String, ObjPending> kv : triplePending.entrySet()) {
          String obj = kv.getKey();
          String key = makeKey(sub, pred, obj);
          if (!hasMatchingArc(obj, arcs) && !STATE_EXISTS.equals(existenceCache.get(key))) {
            if (verbose) {
              logger.info("Missing triple in DC {}", key);
            }
            flushObjPending(kv.getValue(), COUNTER_MISSING_TRIPLE, MSG_MISSING_TRIPLE);
          }
        }
      }
    }
  }

  private void markBatchFailed(PredicateTracker tracker, List<String> subs) {
    String pred = tracker.predicate;
    for (String sub : subs) {
      SubjectEntry entry = tracker.activeSubjects.get(sub);
      if (entry == null) {
        continue;
      }
      ObjPending emptyPending;
      Map<String, ObjPending> triplePending;
      synchronized (entry) {
        entry.resolved = true;
        entry.failed = true;
        entry.resolvedArcs = null;
        emptyPending = entry.emptyObjPending;
        triplePending = entry.tripleObjPending;
        entry.emptyObjPending = null;
        entry.tripleObjPending = null;
      }

      if (emptyPending != null) {
        existenceCache.putIfAbsent(sub, STATE_FAILED);
      }
      if (triplePending != null) {
        for (String obj : triplePending.keySet()) {
          existenceCache.putIfAbsent(makeKey(sub, pred, obj), STATE_FAILED);
        }
      }

      tracker.activeSubjects.remove(sub, entry);

      if (emptyPending != null && !STATE_EXISTS.equals(existenceCache.get(sub))) {
        flushObjPending(emptyPending, COUNTER_FAILED_DC_CALL, MSG_FAILED_DC_CALL);
      }
      if (triplePending != null) {
        for (Map.Entry<String, ObjPending> kv : triplePending.entrySet()) {
          String key = makeKey(sub, pred, kv.getKey());
          if (!STATE_EXISTS.equals(existenceCache.get(key))) {
            flushObjPending(kv.getValue(), COUNTER_FAILED_DC_CALL, MSG_FAILED_DC_CALL);
          }
        }
      }
    }
  }

  private void cleanupOnFatalError(PredicateTracker tracker, List<String> subs) {
    for (String sub : subs) {
      SubjectEntry entry = tracker.activeSubjects.get(sub);
      if (entry == null) {
        continue;
      }
      synchronized (entry) {
        entry.resolved = true;
        entry.failed = true;
        entry.resolvedArcs = null;
        entry.emptyObjPending = null;
        entry.tripleObjPending = null;
      }
      tracker.activeSubjects.remove(sub, entry);
    }
  }

  private void updateCacheAfterApi(String key, boolean exists) {
    if (exists) {
      existenceCache.put(key, STATE_EXISTS);
    } else {
      // Never downgrade an entry added locally via addLocalGraph/addComplexValueNodes.
      existenceCache.compute(key, (k, prev) -> STATE_EXISTS.equals(prev) ? prev : STATE_MISSING);
    }
  }

  private void flushObjPending(ObjPending pending, String baseCounter, String problemMessage) {
    if (pending.firstKey != null) {
      flushBucket(pending.firstKey, pending.firstBucket, baseCounter, problemMessage);
    }
    if (pending.extraBuckets != null) {
      for (Map.Entry<BucketKey, NotificationBucket> kv : pending.extraBuckets.entrySet()) {
        flushBucket(kv.getKey(), kv.getValue(), baseCounter, problemMessage);
      }
    }
    if (pending.customSubclassCbs != null) {
      for (LogCb cb : pending.customSubclassCbs) {
        cb.logError(baseCounter, problemMessage);
      }
    }
  }

  private void flushBucket(
      BucketKey key, NotificationBucket bucket, String baseCounter, String problemMessage) {
    if (key.targetLog == null || bucket.count <= 0L) {
      return;
    }
    String fullCounter = buildFullCounter(key.counterPrefix, baseCounter, key.counterSuffix);
    boolean isMainLog = (key.targetLog == this.logCtx);

    if (isMainLog && isLocallySaturated(key.level, fullCounter)) {
      flushLongCounter(key.targetLog, key.level, fullCounter, bucket.count);
      return;
    }

    int emittedExemplars = 0;
    for (CompactExemplar exemplar : bucket.exemplars) {
      String msg =
          exemplar.detailsSuffix.isEmpty()
              ? problemMessage
              : problemMessage + exemplar.detailsSuffix;
      key.targetLog.addEntry(key.level, fullCounter, msg, exemplar.fileName, exemplar.lineNum);
      emittedExemplars++;
    }
    if (isMainLog && emittedExemplars > 0) {
      recordLoggedExemplars(key.level, fullCounter, emittedExemplars);
    }

    long remaining = bucket.count - emittedExemplars;
    if (remaining > 0L) {
      flushLongCounter(key.targetLog, key.level, fullCounter, remaining);
    }
  }

  private void logMissingImmediate(LogCb logCb, String obj) {
    if (obj.isEmpty()) {
      logImmediate(logCb, COUNTER_MISSING_REF, MSG_MISSING_REF);
    } else {
      logImmediate(logCb, COUNTER_MISSING_TRIPLE, MSG_MISSING_TRIPLE);
    }
  }

  private void logImmediate(LogCb logCb, String baseCounter, String problemMessage) {
    if (logCb == null) {
      return;
    }
    if (LogCbExtractor.isAvailable() && logCb.getClass() == LogCb.class) {
      BucketKey key = LogCbExtractor.extractBucketKey(logCb);
      if (key.targetLog == null) {
        return;
      }
      String fullCounter = buildFullCounter(key.counterPrefix, baseCounter, key.counterSuffix);
      boolean isMainLog = (key.targetLog == this.logCtx);
      if (isMainLog && isLocallySaturated(key.level, fullCounter)) {
        flushLongCounter(key.targetLog, key.level, fullCounter, 1L);
        return;
      }
      CompactExemplar exemplar = LogCbExtractor.extractExemplar(logCb);
      String msg =
          exemplar.detailsSuffix.isEmpty()
              ? problemMessage
              : problemMessage + exemplar.detailsSuffix;
      key.targetLog.addEntry(key.level, fullCounter, msg, exemplar.fileName, exemplar.lineNum);
      if (isMainLog) {
        recordLoggedExemplars(key.level, fullCounter, 1);
      }
      return;
    }
    logCb.logError(baseCounter, problemMessage);
  }

  private boolean isLocallySaturated(Debug.Log.Level level, String fullCounter) {
    AtomicInteger count = loggedExemplarCounts.get(saturationKey(level, fullCounter));
    return count != null && count.get() >= LogWrapper.MAX_MESSAGES_PER_COUNTER;
  }

  private void recordLoggedExemplars(Debug.Log.Level level, String fullCounter, int added) {
    String key = saturationKey(level, fullCounter);
    AtomicInteger count = loggedExemplarCounts.get(key);
    if (count == null) {
      count = loggedExemplarCounts.computeIfAbsent(key, k -> new AtomicInteger(0));
    }
    if (count.get() < LogWrapper.MAX_MESSAGES_PER_COUNTER) {
      count.addAndGet(added);
    }
  }

  private static String saturationKey(Debug.Log.Level level, String fullCounter) {
    return level.getNumber() + ":" + fullCounter;
  }

  private void awaitInFlightBatches() throws InterruptedException {
    synchronized (drainMonitor) {
      while (inFlightBatches.get() > 0) {
        drainMonitor.wait();
      }
    }
  }

  private boolean hasQueuedSubjects() {
    for (PredicateTracker tracker : trackers.values()) {
      if (!tracker.isQueueEmpty()) {
        return true;
      }
    }
    return false;
  }

  private void rethrowFatalErrorIfAny() throws IOException, InterruptedException {
    Throwable err = fatalError.getAndSet(null);
    if (err == null) {
      return;
    }
    if (err instanceof IOException io) {
      throw io;
    }
    if (err instanceof InterruptedException ie) {
      Thread.currentThread().interrupt();
      throw ie;
    }
    if (err instanceof RuntimeException re) {
      throw re;
    }
    if (err instanceof Error e) {
      throw e;
    }
    throw new IOException("Existence check failed", err);
  }

  private ThreadPoolExecutor getOrCreateHttpExecutor() {
    ThreadPoolExecutor exec = httpExecutor;
    if (exec != null) {
      return exec;
    }
    synchronized (executorInitLock) {
      exec = httpExecutor;
      if (exec == null) {
        ThreadFactory factory =
            r -> {
              Thread t = new Thread(r, "dc-existence-http-" + threadIdSeq.getAndIncrement());
              t.setDaemon(true);
              return t;
            };
        exec =
            new ThreadPoolExecutor(
                apiConcurrency,
                apiConcurrency,
                EXECUTOR_KEEP_ALIVE_SECONDS,
                TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(),
                factory);
        exec.allowCoreThreadTimeOut(true);
        httpExecutor = exec;
      }
      return exec;
    }
  }

  private ScheduledThreadPoolExecutor getOrCreateLingerScheduler() {
    ScheduledThreadPoolExecutor scheduler = lingerScheduler;
    if (scheduler != null) {
      return scheduler;
    }
    synchronized (executorInitLock) {
      scheduler = lingerScheduler;
      if (scheduler == null) {
        ThreadFactory factory =
            r -> {
              Thread t = new Thread(r, "dc-existence-linger");
              t.setDaemon(true);
              return t;
            };
        scheduler = new ScheduledThreadPoolExecutor(1, factory);
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.setKeepAliveTime(EXECUTOR_KEEP_ALIVE_SECONDS, TimeUnit.SECONDS);
        scheduler.allowCoreThreadTimeOut(true);
        lingerScheduler = scheduler;
      }
      return scheduler;
    }
  }

  private static boolean hasAnyArc(List<V2NodeResponse.NodeInfo> arcs) {
    return arcs != null && !arcs.isEmpty();
  }

  private static boolean hasMatchingArc(String obj, List<V2NodeResponse.NodeInfo> arcs) {
    if (arcs == null || arcs.isEmpty()) {
      return false;
    }
    for (V2NodeResponse.NodeInfo info : arcs) {
      if (obj.equals(info.dcid)) {
        return true;
      }
    }
    return false;
  }

  private static String buildFullCounter(String prefix, String baseCounter, String suffix) {
    String counter = baseCounter;
    if (prefix != null && !prefix.isEmpty()) {
      counter = prefix + "_" + counter;
    }
    if (suffix != null && !suffix.isEmpty()) {
      counter = counter + "_" + suffix;
    }
    return counter;
  }

  private static String makeKey(String s, String p, String o) {
    if (o.isEmpty()) {
      return s;
    }
    return s + "," + p + "," + o;
  }

  private static MethodHandle findIncrementCounterLongHandle() {
    try {
      return MethodHandles.publicLookup()
          .findVirtual(
              LogWrapper.class,
              "incrementCounterBy",
              MethodType.methodType(void.class, Debug.Log.Level.class, String.class, long.class));
    } catch (NoSuchMethodException | IllegalAccessException e) {
      return null;
    }
  }

  // Per-predicate queue and active subject map.
  private static final class PredicateTracker {
    final String predicate;
    final ConcurrentHashMap<String, SubjectEntry> activeSubjects = new ConcurrentHashMap<>();
    final Object queueLock = new Object();
    List<String> queuedSubjects = new ArrayList<>();
    long firstQueuedNanos = 0L;

    PredicateTracker(String predicate) {
      this.predicate = predicate;
    }

    boolean isQueueEmpty() {
      synchronized (queueLock) {
        return queuedSubjects.isEmpty();
      }
    }

    long remainingLingerNanos(long nowNanos, long lingerNanos) {
      synchronized (queueLock) {
        if (queuedSubjects.isEmpty()) {
          return -1L;
        }
        long elapsed = nowNanos - firstQueuedNanos;
        return Math.max(0L, lingerNanos - elapsed);
      }
    }

    List<String> drainAllQueued() {
      synchronized (queueLock) {
        if (queuedSubjects.isEmpty()) {
          return null;
        }
        List<String> drained = queuedSubjects;
        queuedSubjects = new ArrayList<>();
        firstQueuedNanos = 0L;
        return drained;
      }
    }

    List<String> drainUpTo(int maxCount) {
      synchronized (queueLock) {
        if (queuedSubjects.isEmpty()) {
          return null;
        }
        if (queuedSubjects.size() <= maxCount) {
          List<String> drained = queuedSubjects;
          queuedSubjects = new ArrayList<>();
          firstQueuedNanos = 0L;
          return drained;
        }
        List<String> head = new ArrayList<>(queuedSubjects.subList(0, maxCount));
        List<String> tail =
            new ArrayList<>(queuedSubjects.subList(maxCount, queuedSubjects.size()));
        queuedSubjects = tail;
        firstQueuedNanos = System.nanoTime();
        return head;
      }
    }

    void requeueSubjects(List<String> subs) {
      synchronized (queueLock) {
        if (queuedSubjects.isEmpty()) {
          firstQueuedNanos = System.nanoTime();
        }
        queuedSubjects.addAll(subs);
      }
    }
  }

  // Per-(predicate, subject) state while queued or in-flight.
  private static final class SubjectEntry {
    boolean resolved = false;
    boolean failed = false;
    List<V2NodeResponse.NodeInfo> resolvedArcs = null;

    // Inline fast slot for node checks (obj == "").
    ObjPending emptyObjPending = null;
    // Lazy map for triple checks (!obj.isEmpty()).
    Map<String, ObjPending> tripleObjPending = null;

    void addPending(String obj, LogCb logCb) {
      ObjPending pending;
      if (obj.isEmpty()) {
        if (emptyObjPending == null) {
          emptyObjPending = new ObjPending();
        }
        pending = emptyObjPending;
      } else {
        if (tripleObjPending == null) {
          tripleObjPending = new HashMap<>(2);
        }
        pending = tripleObjPending.computeIfAbsent(obj, k -> new ObjPending());
      }
      pending.record(logCb);
    }
  }

  // Deduplicates pending notifications per (targetLog, level, counterPrefix, counterSuffix).
  private static final class ObjPending {
    BucketKey firstKey = null;
    NotificationBucket firstBucket = null;
    Map<BucketKey, NotificationBucket> extraBuckets = null;
    List<LogCb> customSubclassCbs = null;

    void record(LogCb logCb) {
      if (logCb == null) {
        return;
      }
      if (!LogCbExtractor.isAvailable() || logCb.getClass() != LogCb.class) {
        if (customSubclassCbs == null) {
          customSubclassCbs = new ArrayList<>(2);
        }
        customSubclassCbs.add(logCb);
        return;
      }

      BucketKey key = LogCbExtractor.extractBucketKey(logCb);
      NotificationBucket bucket = getOrCreateBucket(key);
      bucket.count++;
      if (bucket.exemplars.size() < LogWrapper.MAX_MESSAGES_PER_COUNTER) {
        bucket.exemplars.add(LogCbExtractor.extractExemplar(logCb));
      }
    }

    private NotificationBucket getOrCreateBucket(BucketKey key) {
      if (firstKey == null) {
        firstKey = key;
        firstBucket = new NotificationBucket();
        return firstBucket;
      }
      if (firstKey.equals(key)) {
        return firstBucket;
      }
      if (extraBuckets == null) {
        extraBuckets = new HashMap<>(2);
      }
      return extraBuckets.computeIfAbsent(key, k -> new NotificationBucket());
    }
  }

  private static final class NotificationBucket {
    long count = 0L;
    final List<CompactExemplar> exemplars = new ArrayList<>(4);
  }

  private static final class BucketKey {
    final LogWrapper targetLog;
    final Debug.Log.Level level;
    final String counterPrefix;
    final String counterSuffix;

    BucketKey(
        LogWrapper targetLog, Debug.Log.Level level, String counterPrefix, String counterSuffix) {
      this.targetLog = targetLog;
      this.level = level;
      this.counterPrefix = counterPrefix == null ? "" : counterPrefix;
      this.counterSuffix = counterSuffix == null ? "" : counterSuffix;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) return true;
      if (!(o instanceof BucketKey other)) return false;
      return targetLog == other.targetLog
          && level == other.level
          && counterPrefix.equals(other.counterPrefix)
          && counterSuffix.equals(other.counterSuffix);
    }

    @Override
    public int hashCode() {
      int h = System.identityHashCode(targetLog);
      h = 31 * h + (level == null ? 0 : level.ordinal());
      h = 31 * h + counterPrefix.hashCode();
      h = 31 * h + counterSuffix.hashCode();
      return h;
    }
  }

  private static final class CompactExemplar {
    final String detailsSuffix;
    final String fileName;
    final long lineNum;

    CompactExemplar(String detailsSuffix, String fileName, long lineNum) {
      this.detailsSuffix = detailsSuffix;
      this.fileName = fileName;
      this.lineNum = lineNum;
    }
  }

  // Extracts lightweight fields from LogCb immediately so pending checks never retain LogCb or
  // protobuf PropertyValues nodes. Uses same-package privateLookupIn MethodHandles (no JVM flags
  // required) with graceful fallback if LogCb's internals ever differ.
  private static final class LogCbExtractor {
    private static final String DEFAULT_FILE = "FileNotSet.idk";
    private static final long DEFAULT_LINE = -1L;

    private static final MethodHandle LOG_CTX_GETTER;
    private static final MethodHandle LOG_LEVEL_GETTER;
    private static final MethodHandle NODE_GETTER;
    private static final MethodHandle FILE_NAME_GETTER;
    private static final MethodHandle LINE_NUM_GETTER;
    private static final MethodHandle COUNTER_PREFIX_GETTER;
    private static final MethodHandle COUNTER_SUFFIX_GETTER;
    private static final MethodHandle GET_FINAL_MESSAGE;
    private static final boolean AVAILABLE;

    static {
      MethodHandle logCtx = null;
      MethodHandle logLevel = null;
      MethodHandle node = null;
      MethodHandle fileName = null;
      MethodHandle lineNum = null;
      MethodHandle prefix = null;
      MethodHandle suffix = null;
      MethodHandle getFinalMessage = null;
      boolean ok = false;
      try {
        MethodHandles.Lookup lookup =
            MethodHandles.privateLookupIn(LogCb.class, MethodHandles.lookup());
        logCtx = lookup.findGetter(LogCb.class, "logCtx", LogWrapper.class);
        logLevel = lookup.findGetter(LogCb.class, "logLevel", Debug.Log.Level.class);
        fileName = lookup.findGetter(LogCb.class, "fileName", String.class);
        lineNum = lookup.findGetter(LogCb.class, "lineNum", long.class);
        node = findOptionalGetter(lookup, "node", Mcf.McfGraph.PropertyValues.class);
        prefix = findOptionalGetter(lookup, "counter_prefix", String.class);
        if (prefix == null) {
          prefix = findOptionalGetter(lookup, "counterPrefix", String.class);
        }
        suffix = findOptionalGetter(lookup, "counter_suffix", String.class);
        if (suffix == null) {
          suffix = findOptionalGetter(lookup, "counterSuffix", String.class);
        }
        getFinalMessage =
            lookup.findSpecial(
                LogCb.class,
                "getFinalMessage",
                MethodType.methodType(String.class, String.class),
                LogCb.class);
        ok = (prefix != null && suffix != null);
      } catch (Throwable t) {
        logger.debug("Compact LogCb extraction unavailable; falling back to LogCb retention", t);
      }
      LOG_CTX_GETTER = logCtx;
      LOG_LEVEL_GETTER = logLevel;
      NODE_GETTER = node;
      FILE_NAME_GETTER = fileName;
      LINE_NUM_GETTER = lineNum;
      COUNTER_PREFIX_GETTER = prefix;
      COUNTER_SUFFIX_GETTER = suffix;
      GET_FINAL_MESSAGE = getFinalMessage;
      AVAILABLE = ok;
    }

    private static MethodHandle findOptionalGetter(
        MethodHandles.Lookup lookup, String fieldName, Class<?> fieldType) {
      try {
        return lookup.findGetter(LogCb.class, fieldName, fieldType);
      } catch (NoSuchFieldException | IllegalAccessException e) {
        return null;
      }
    }

    static boolean isAvailable() {
      return AVAILABLE;
    }

    static BucketKey extractBucketKey(LogCb logCb) {
      try {
        LogWrapper targetLog = (LogWrapper) LOG_CTX_GETTER.invokeExact(logCb);
        Debug.Log.Level level = (Debug.Log.Level) LOG_LEVEL_GETTER.invokeExact(logCb);
        String prefix = (String) COUNTER_PREFIX_GETTER.invokeExact(logCb);
        String suffix = (String) COUNTER_SUFFIX_GETTER.invokeExact(logCb);
        return new BucketKey(targetLog, level, prefix, suffix);
      } catch (Throwable t) {
        throw new IllegalStateException("Failed to extract LogCb metadata", t);
      }
    }

    static CompactExemplar extractExemplar(LogCb logCb) {
      try {
        String detailsSuffix = (String) GET_FINAL_MESSAGE.invokeExact(logCb, "");
        String file;
        long line;
        Mcf.McfGraph.PropertyValues node =
            NODE_GETTER == null
                ? null
                : (Mcf.McfGraph.PropertyValues) NODE_GETTER.invokeExact(logCb);
        if (node != null) {
          if (node.getLocationsCount() > 0) {
            LogLocation.Location loc = node.getLocations(0);
            file = loc.getFile();
            line = loc.getLineNumber();
          } else {
            file = DEFAULT_FILE;
            line = DEFAULT_LINE;
          }
        } else {
          file = (String) FILE_NAME_GETTER.invokeExact(logCb);
          line = (long) LINE_NUM_GETTER.invokeExact(logCb);
        }
        return new CompactExemplar(
            Objects.requireNonNullElse(detailsSuffix, ""),
            Objects.requireNonNullElse(file, DEFAULT_FILE),
            line);
      } catch (Throwable t) {
        throw new IllegalStateException("Failed to extract LogCb exemplar", t);
      }
    }
  }
}
