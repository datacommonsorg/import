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

package org.datacommons.ingestion.pipeline.incremental;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.function.Consumer;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.gcp.spanner.MutationGroup;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;

/**
 * Partitions {@link MutationGroup}s into contiguous Spanner Primary-Key range buckets via {@link
 * GroupByKey} and sorts each bucket in exact PK order before emitting into {@code
 * SpannerIO.write().grouped()}.
 *
 * <p>Unlike {@code Reshuffle.viaRandomKey()} (which scatters adjacent keys across all workers and
 * forces slow cross-split 2PC commits), range-bucket partitioning preserves Spanner key locality so
 * {@code GatherSortCreateBatches} packs 2,000-row / 1 MiB batches into single-split commits while
 * keeping buckets bounded (~10k keys) for full worker parallelism.
 */
public final class SpannerKeyRangePartition
    extends PTransform<PCollection<KV<String, MutationGroup>>, PCollection<MutationGroup>> {

  /**
   * NUL separator sorts before all printable characters, preserving tuple lexicographical order.
   */
  public static final char KEY_SEP = '\0';

  static final int DEFAULT_MAX_SORT_CHUNK_SIZE = 50_000;

  private final SerializableFunction<String, String> bucketFn;
  private final int maxSortChunkSize;

  private SpannerKeyRangePartition(
      SerializableFunction<String, String> bucketFn, int maxSortChunkSize) {
    if (maxSortChunkSize <= 0) {
      throw new IllegalArgumentException("maxSortChunkSize must be > 0");
    }
    this.bucketFn = bucketFn;
    this.maxSortChunkSize = maxSortChunkSize;
  }

  /** Partitions {@code Node} mutations keyed by {@code subject_id}. */
  public static SpannerKeyRangePartition forNode() {
    return new SpannerKeyRangePartition(
        SpannerKeyRangePartition::nodeBucket, DEFAULT_MAX_SORT_CHUNK_SIZE);
  }

  /**
   * Partitions {@code Edge} mutations keyed by {@code subject_id + "\0" + predicate + "\0" +
   * object_id (+ "\0" + provenance)}.
   */
  public static SpannerKeyRangePartition forEdge() {
    return new SpannerKeyRangePartition(
        SpannerKeyRangePartition::edgeBucket, DEFAULT_MAX_SORT_CHUNK_SIZE);
  }

  /**
   * Partitions {@code TimeSeries} / interleaved {@code Observation} mutations keyed by {@code
   * variable_measured + "\0" + entity1 + "\0" + extra_entities_id + "\0" + facet_id}.
   */
  public static SpannerKeyRangePartition forTimeSeries() {
    return new SpannerKeyRangePartition(
        SpannerKeyRangePartition::timeSeriesBucket, DEFAULT_MAX_SORT_CHUNK_SIZE);
  }

  /** Package-private for unit testing chunked sorting behavior. */
  static SpannerKeyRangePartition withBucketFnAndChunkSize(
      SerializableFunction<String, String> bucketFn, int maxSortChunkSize) {
    return new SpannerKeyRangePartition(bucketFn, maxSortChunkSize);
  }

  /** Builds a canonical PK sort key for {@code Node(subject_id)}. */
  public static String nodePk(String subjectId) {
    return nonNull(subjectId);
  }

  /**
   * Builds a canonical PK sort key for {@code Edge(subject_id, predicate, object_id, provenance)}.
   */
  public static String edgePk(
      String subjectId, String predicate, String objectId, String provenance) {
    return nonNull(subjectId)
        + KEY_SEP
        + nonNull(predicate)
        + KEY_SEP
        + nonNull(objectId)
        + KEY_SEP
        + nonNull(provenance);
  }

  /**
   * Builds a canonical PK sort key for {@code TimeSeries(variable_measured, entity1,
   * extra_entities_id, facet_id)} (and interleaved {@code Observation}).
   */
  public static String timeSeriesPk(
      String variableMeasured, String entity1, String extraEntitiesId, String facetId) {
    return nonNull(variableMeasured)
        + KEY_SEP
        + nonNull(entity1)
        + KEY_SEP
        + nonNull(extraEntitiesId)
        + KEY_SEP
        + nonNull(facetId);
  }

  /**
   * Extracts a contiguous range prefix from an entity/subject ID by stripping the last 4 characters
   * (down to a minimum prefix length of 4) for IDs longer than 8 characters, and keeping short IDs
   * ({@code length <= 8}) intact.
   *
   * <p>For example:
   *
   * <ul>
   *   <li>{@code "benchEntity/12345678"} -&gt; {@code "benchEntity/1234"} (at most 10,000
   *       contiguous numeric IDs per bucket)
   *   <li>{@code "megaPlace/12345678"} -&gt; {@code "megaPlace/1234"}
   *   <li>{@code "geoId/06"} -&gt; {@code "geoId/06"}
   * </ul>
   */
  public static String prefixBucket(String id) {
    if (id == null || id.isEmpty()) {
      return "";
    }
    if (id.length() <= 8) {
      return id;
    }
    int prefixLen = Math.max(4, id.length() - 4);
    return id.substring(0, prefixLen);
  }

  /** Bucket key for {@code Node(subject_id)}. */
  public static String nodeBucket(String pk) {
    return prefixBucket(pk);
  }

  /** Bucket key for {@code Edge(subject_id, predicate, object_id, provenance)}. */
  public static String edgeBucket(String pk) {
    if (pk == null || pk.isEmpty()) {
      return "";
    }
    int sep = pk.indexOf(KEY_SEP);
    String subjectId = sep >= 0 ? pk.substring(0, sep) : pk;
    return prefixBucket(subjectId);
  }

  /** Bucket key for {@code TimeSeries(variable_measured, entity1, extra_entities_id, facet_id)}. */
  public static String timeSeriesBucket(String pk) {
    if (pk == null || pk.isEmpty()) {
      return "";
    }
    int firstSep = pk.indexOf(KEY_SEP);
    if (firstSep < 0) {
      return prefixBucket(pk);
    }
    String variableMeasured = pk.substring(0, firstSep);
    int secondSep = pk.indexOf(KEY_SEP, firstSep + 1);
    String entity1 =
        secondSep >= 0 ? pk.substring(firstSep + 1, secondSep) : pk.substring(firstSep + 1);
    return variableMeasured + KEY_SEP + prefixBucket(entity1);
  }

  private static String nonNull(String s) {
    return s != null ? s : "";
  }

  @Override
  public PCollection<MutationGroup> expand(PCollection<KV<String, MutationGroup>> input) {
    KvCoder<String, KV<String, MutationGroup>> bucketedCoder =
        KvCoder.of(
            StringUtf8Coder.of(),
            KvCoder.of(StringUtf8Coder.of(), SerializableCoder.of(MutationGroup.class)));

    return input
        .apply("AssignPkRangeBucket", ParDo.of(new AssignBucketFn(bucketFn)))
        .setCoder(bucketedCoder)
        .apply("GroupByPkRangeBucket", GroupByKey.create())
        .apply("SortAndEmitPkRangeBucket", ParDo.of(new SortAndEmitBucketFn(maxSortChunkSize)))
        .setCoder(SerializableCoder.of(MutationGroup.class));
  }

  private static final class AssignBucketFn
      extends DoFn<KV<String, MutationGroup>, KV<String, KV<String, MutationGroup>>> {
    private final SerializableFunction<String, String> bucketFn;

    AssignBucketFn(SerializableFunction<String, String> bucketFn) {
      this.bucketFn = bucketFn;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, MutationGroup> element,
        OutputReceiver<KV<String, KV<String, MutationGroup>>> out) {
      String pk = element.getKey() != null ? element.getKey() : "";
      out.output(KV.of(bucketFn.apply(pk), KV.of(pk, element.getValue())));
    }
  }

  private static final class SortAndEmitBucketFn
      extends DoFn<KV<String, Iterable<KV<String, MutationGroup>>>, MutationGroup> {
    private final int maxSortChunkSize;

    SortAndEmitBucketFn(int maxSortChunkSize) {
      this.maxSortChunkSize = maxSortChunkSize;
    }

    @ProcessElement
    public void processElement(
        @Element KV<String, Iterable<KV<String, MutationGroup>>> bucket,
        OutputReceiver<MutationGroup> out) {
      sortAndEmitBucket(bucket.getValue(), maxSortChunkSize, out::output);
    }
  }

  /** Package-private for deterministic unit testing of in-bucket PK sorting and chunking. */
  static void sortAndEmitBucket(
      Iterable<KV<String, MutationGroup>> items,
      int maxSortChunkSize,
      Consumer<MutationGroup> emitter) {
    List<KV<String, MutationGroup>> buffer = new ArrayList<>();
    for (KV<String, MutationGroup> item : items) {
      buffer.add(item);
      if (buffer.size() >= maxSortChunkSize) {
        sortAndEmitChunk(buffer, emitter);
        buffer.clear();
      }
    }
    if (!buffer.isEmpty()) {
      sortAndEmitChunk(buffer, emitter);
    }
  }

  private static void sortAndEmitChunk(
      List<KV<String, MutationGroup>> buffer, Consumer<MutationGroup> emitter) {
    buffer.sort(Comparator.comparing(KV::getKey));
    for (KV<String, MutationGroup> kv : buffer) {
      emitter.accept(kv.getValue());
    }
  }
}
