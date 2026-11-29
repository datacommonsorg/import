package org.datacommons.util;

import java.io.IOException;
import java.net.http.HttpClient;
import java.rmi.UnexpectedException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.datacommons.proto.Mcf;

// Resolves nodes with external IDs by calling DC Resolution API.
//
// This class is used as follows:
// 1. Do N submitNode calls (which collect external IDs lock-free into concurrent sets)
// 2. Call drainRemoteCalls() (to drain all RPCs)
// 3. Do M resolveNode calls (lock-free reads from resolved maps)
//
// If this order is not followed, errors will be thrown.
// This class is thread-safe.
public class ExternalIdResolver {
  private static final Logger logger = LogManager.getLogger(ExternalIdResolver.class);

  // Let tests modify it.
  static int MAX_RESOLUTION_BATCH_IDS = 500;

  private volatile boolean drained = false;
  private final Object drainLock = new Object();
  private final boolean verbose;
  private final LogWrapper logCtx;
  private final HttpClient httpClient;
  private final CoordinatesResolver coordinatesResolver;
  private final PropertyResolver propertyResolver;

  public ExternalIdResolver(
      HttpClient httpClient, boolean doCoordinatesResolution, boolean verbose, LogWrapper logCtx) {
    this.httpClient = httpClient;
    this.verbose = verbose;
    this.logCtx = logCtx;
    ReconClient reconClient = new ReconClient(httpClient, logCtx, MAX_RESOLUTION_BATCH_IDS);
    this.propertyResolver = new PropertyResolver(reconClient, logCtx);
    if (doCoordinatesResolution) {
      this.coordinatesResolver = new CoordinatesResolver(reconClient);
    } else {
      this.coordinatesResolver = null;
    }
  }

  public void submitNode(Mcf.McfGraph.PropertyValues node)
      throws IOException, InterruptedException {
    if (drained) {
      throw new UnexpectedException("Cannot call submitMcf after drainRemoteCalls!");
    }
    // Check resolvable type lock-free before doing any work (most CSV rows are
    // StatVarObservations).
    if (!McfUtil.isResolvableType(node)) {
      return;
    }

    propertyResolver.submitResolvable(node);

    if (coordinatesResolver != null) {
      coordinatesResolver.submit(node);
    }
  }

  public void drainRemoteCalls() throws IOException, InterruptedException {
    if (drained) {
      return;
    }
    synchronized (drainLock) {
      if (drained) {
        return;
      }
      propertyResolver.drain();
      if (coordinatesResolver != null) {
        coordinatesResolver.drain();
      }
      drained = true;
    }
  }

  // Resolves the given node, if possible, and returns the node's DCID if resolved. If not,
  // returns empty string, and updates "logCtx" with appropriate error.
  //
  // REQUIRES: drainRemoteCalls() is called.
  public String resolveNode(String nodeId, Mcf.McfGraph.PropertyValues node)
      throws UnexpectedException {
    if (!drained) {
      throw new UnexpectedException("Cannot call resolveNode before drainRemoteCalls!");
    }

    // Nothing to do if not resolvable.
    if (!McfUtil.isResolvableType(node)) {
      return "";
    }

    // 1. Try resolving using properties.
    Optional<String> dcid = propertyResolver.resolve(nodeId, node);
    if (dcid.isPresent()) {
      return dcid.get();
    }

    // 2. Try resolving using coordinates.
    if (coordinatesResolver != null) {
      return coordinatesResolver.resolve(node).orElse("");
    }
    return "";
  }

  public void addLocalGraph(Mcf.McfGraph.PropertyValues node) {
    // Skip doing anything with unresolvable types.
    if (!McfUtil.isResolvableType(node)) {
      return;
    }

    String dcid = McfUtil.getPropVal(node, Vocabulary.DCID);
    if (dcid.isEmpty()) {
      return;
    }

    Map<String, Set<String>> externalIds = McfUtil.getExternalIds(node);
    for (Map.Entry<String, Set<String>> externalId : externalIds.entrySet()) {
      String externalIdProp = externalId.getKey();
      Set<String> externalIdValues = externalId.getValue();
      for (String externalIdValue : externalIdValues) {
        addToMappedIds(externalIdProp, externalIdValue, dcid);
      }
    }
  }

  public void addLocalGraph(Mcf.McfGraph graph) {
    for (Map.Entry<String, Mcf.McfGraph.PropertyValues> nodeEntry :
        graph.getNodesMap().entrySet()) {
      addLocalGraph(nodeEntry.getValue());
    }
  }

  // Returns true if this node is of a type that is resolvable by the ID mapper.

  private void addToMappedIds(String prop, String extId, String dcid) {
    propertyResolver.addResolvedId(prop, extId, dcid);
  }
}
