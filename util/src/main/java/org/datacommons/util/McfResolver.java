package org.datacommons.util;

import java.rmi.UnexpectedException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.datacommons.proto.Debug;
import org.datacommons.proto.Mcf;

// Resolves an in-memory sub-graph by assigning DCIDs to nodes and replacing local-refs with DCIDs,
// doing so over multiple rounds as long as IDs are being assigned or replaced.
//
// If a node is left with an unassigned DCID or an unreplaced local-ref, it is considered failed.
public class McfResolver {
  private static final Logger logger = LogManager.getLogger(McfResolver.class);
  private static final int ROUND_PROGRESS_LOG_INTERVAL = 1000;

  private final ExternalIdResolver idResolver;
  private final Mcf.McfGraph inputGraph;
  private final LogWrapper logCtx;
  private final boolean verbose;
  private Mcf.McfGraph resolvedResult;
  private Mcf.McfGraph failedResult;

  public McfResolver(
      Mcf.McfGraph subGraph, boolean verbose, ExternalIdResolver idResolver, LogWrapper logCtx) {
    this.idResolver = idResolver;
    this.logCtx = logCtx;
    this.verbose = verbose;
    this.inputGraph = subGraph;
  }

  public void resolve() throws UnexpectedException {
    if (inputGraph.getNodesCount() == 0) {
      resolvedResult = inputGraph;
      failedResult = Mcf.McfGraph.getDefaultInstance();
      return;
    }

    if (!hasAnyLocalRef(inputGraph)) {
      resolveWithoutLocalRefs();
      return;
    }

    resolveWithLocalRefs();
  }

  public Mcf.McfGraph resolvedGraph() {
    return resolvedResult != null ? resolvedResult : inputGraph;
  }

  public Mcf.McfGraph failedGraph() {
    return failedResult != null ? failedResult : Mcf.McfGraph.getDefaultInstance();
  }

  private static boolean hasAnyLocalRef(Mcf.McfGraph graph) {
    for (Mcf.McfGraph.PropertyValues node : graph.getNodesMap().values()) {
      if (nodeHasLocalRef(node)) {
        return true;
      }
    }
    return false;
  }

  private static boolean nodeHasLocalRef(Mcf.McfGraph.PropertyValues node) {
    for (Mcf.McfGraph.Values vals : node.getPvsMap().values()) {
      for (int i = 0, n = vals.getTypedValuesCount(); i < n; i++) {
        Mcf.McfGraph.TypedValue tv = vals.getTypedValues(i);
        if (tv.getType() == Mcf.ValueType.UNRESOLVED_REF
            && tv.getValue().startsWith(Vocabulary.INTERNAL_REF_PREFIX)) {
          return true;
        }
      }
    }
    return false;
  }

  // Fast path when no TypedValue in the graph is an 'l:' local reference.
  // Skips all replaceLocalRefs passes and full-graph map snapshots while preserving exact
  // DCIDs, keyStrings, PV ordering, error messages, and resolved/failed graph semantics.
  private void resolveWithoutLocalRefs() throws UnexpectedException {
    if (verbose) {
      logger.info("LocalRef Replacement Round 1 :: 0 replaced, 0 failed, 0 remaining, 0 ms");
    }

    long assignStartMillis = verbose ? System.currentTimeMillis() : 0L;
    int totalNodes = inputGraph.getNodesCount();

    if (totalNodes == 1) {
      Map.Entry<String, Mcf.McfGraph.PropertyValues> entry =
          inputGraph.getNodesMap().entrySet().iterator().next();
      String nodeId = entry.getKey();
      Mcf.McfGraph.PropertyValues node = entry.getValue();

      int numUpdated = 0;
      int numFailed = 0;
      if (!McfUtil.getPropVal(node, Vocabulary.DCID).isEmpty()) {
        resolvedResult = inputGraph;
        failedResult = Mcf.McfGraph.getDefaultInstance();
      } else {
        AssignmentMode assignmentMode = getAssignmentMode(node);
        DcidGenerator.Result result = generateDcid(nodeId, node, assignmentMode);
        if (!result.dcid.isEmpty()) {
          numUpdated = 1;
          Mcf.McfGraph.PropertyValues.Builder nb = node.toBuilder();
          if (!result.keyString.isEmpty()) {
            nb.putPvs(
                Vocabulary.KEY_STRING, McfUtil.newValues(Mcf.ValueType.TEXT, result.keyString));
          }
          nb.putPvs(Vocabulary.DCID, McfUtil.newValues(Mcf.ValueType.TEXT, result.dcid));
          Mcf.McfGraph.Builder gb = Mcf.McfGraph.newBuilder();
          if (inputGraph.hasType()) {
            gb.setType(inputGraph.getType());
          }
          gb.putNodes(nodeId, nb.build());
          resolvedResult = gb.build();
          failedResult = Mcf.McfGraph.getDefaultInstance();
        } else {
          numFailed = 1;
          String firstType = getFirstType(node);
          String userMessage =
              "Failed to assign DCID :: type: '" + firstType + "', node: '" + nodeId + "'";
          logCtx.addEntry(
              Debug.Log.Level.LEVEL_ERROR,
              "Resolution_DcidAssignmentFailure_" + firstType,
              userMessage,
              node.getLocationsList());
          if (verbose) {
            logger.info("AssignDcids :: failed node " + nodeId);
          }
          Mcf.McfGraph.PropertyValues.Builder nb = node.toBuilder();
          nb.setErrorMessage(userMessage);
          failedResult = Mcf.McfGraph.newBuilder().putNodes(nodeId, nb.build()).build();
          Mcf.McfGraph.Builder gb = Mcf.McfGraph.newBuilder();
          if (inputGraph.hasType()) {
            gb.setType(inputGraph.getType());
          }
          resolvedResult = gb.build();
        }
      }

      if (verbose) {
        logger.info(
            "DCID Assignment Round 1 :: "
                + numUpdated
                + " assigned, "
                + numFailed
                + " failed, 0 remaining, "
                + (System.currentTimeMillis() - assignStartMillis)
                + " ms");
        if (numUpdated > 0) {
          logger.info(
              "LocalRef Replacement Round 2 :: 0 replaced, "
                  + numFailed
                  + " failed, 0 remaining, 0 ms");
        }
      }
      return;
    }

    Mcf.McfGraph.Builder outputBuilder = null;
    Mcf.McfGraph.Builder failedBuilder = null;
    int numUpdated = 0;
    int processedNodes = 0;
    for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry :
        inputGraph.getNodesMap().entrySet()) {
      String nodeId = entry.getKey();
      Mcf.McfGraph.PropertyValues node = entry.getValue();
      if (McfUtil.getPropVal(node, Vocabulary.DCID).isEmpty()) {
        AssignmentMode assignmentMode = getAssignmentMode(node);
        DcidGenerator.Result result = generateDcid(nodeId, node, assignmentMode);
        if (!result.dcid.isEmpty()) {
          numUpdated++;
          Mcf.McfGraph.PropertyValues.Builder nb = node.toBuilder();
          if (!result.keyString.isEmpty()) {
            nb.putPvs(
                Vocabulary.KEY_STRING, McfUtil.newValues(Mcf.ValueType.TEXT, result.keyString));
          }
          nb.putPvs(Vocabulary.DCID, McfUtil.newValues(Mcf.ValueType.TEXT, result.dcid));
          if (outputBuilder == null) {
            outputBuilder = inputGraph.toBuilder();
          }
          outputBuilder.putNodes(nodeId, nb.build());
        } else {
          String firstType = getFirstType(node);
          String userMessage =
              "Failed to assign DCID :: type: '" + firstType + "', node: '" + nodeId + "'";
          logCtx.addEntry(
              Debug.Log.Level.LEVEL_ERROR,
              "Resolution_DcidAssignmentFailure_" + firstType,
              userMessage,
              node.getLocationsList());
          Mcf.McfGraph.PropertyValues.Builder nb = node.toBuilder();
          nb.setErrorMessage(userMessage);
          if (outputBuilder == null) {
            outputBuilder = inputGraph.toBuilder();
          }
          if (failedBuilder == null) {
            failedBuilder = Mcf.McfGraph.newBuilder();
          }
          if (verbose) {
            logger.info("AssignDcids :: failed node " + nodeId);
          }
          failedBuilder.putNodes(nodeId, nb.build());
          outputBuilder.removeNodes(nodeId);
        }
      }
      processedNodes++;
      logRoundProgress("DCID Assignment", processedNodes, totalNodes, assignStartMillis);
    }

    int numFailed = failedBuilder != null ? failedBuilder.getNodesCount() : 0;
    if (verbose) {
      logger.info(
          "DCID Assignment Round 1 :: "
              + numUpdated
              + " assigned, "
              + numFailed
              + " failed, 0 remaining, "
              + (System.currentTimeMillis() - assignStartMillis)
              + " ms");
      if (numUpdated > 0) {
        logger.info(
            "LocalRef Replacement Round 2 :: 0 replaced, "
                + numFailed
                + " failed, 0 remaining, 0 ms");
      }
    }

    resolvedResult = outputBuilder != null ? outputBuilder.build() : inputGraph;
    failedResult =
        failedBuilder != null ? failedBuilder.build() : Mcf.McfGraph.getDefaultInstance();
  }

  private void resolveWithLocalRefs() throws UnexpectedException {
    LinkedHashMap<String, Mcf.McfGraph.PropertyValues> activeNodes =
        new LinkedHashMap<>(inputGraph.getNodesMap());
    LinkedHashMap<String, Mcf.McfGraph.PropertyValues> failedNodes = new LinkedHashMap<>();
    LinkedHashSet<String> nodesWithLocalRefs = new LinkedHashSet<>();
    LinkedHashSet<String> nodesWithoutDcid = new LinkedHashSet<>();

    for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry : activeNodes.entrySet()) {
      String nodeId = entry.getKey();
      Mcf.McfGraph.PropertyValues node = entry.getValue();
      if (nodeHasLocalRef(node)) {
        nodesWithLocalRefs.add(nodeId);
      }
      if (McfUtil.getPropVal(node, Vocabulary.DCID).isEmpty()) {
        nodesWithoutDcid.add(nodeId);
      }
    }

    int round = 0;
    RoundResult localRefReplacement = new RoundResult();
    RoundResult dcidAssignment = new RoundResult();
    while (true) {
      if (round == 0 || dcidAssignment.numUpdated > 0) {
        // First round, or a new DCID got assigned, so we might have a local-ref to replace.
        long replaceLocalRefsStartMillis = verbose ? System.currentTimeMillis() : 0L;
        localRefReplacement =
            replaceLocalRefs(
                activeNodes, failedNodes, nodesWithLocalRefs, replaceLocalRefsStartMillis);
        if (verbose) {
          logger.info(
              "LocalRef Replacement Round "
                  + (round + 1)
                  + " :: "
                  + localRefReplacement.numUpdated
                  + " replaced, "
                  + failedNodes.size()
                  + " failed, "
                  + localRefReplacement.needsWork.size()
                  + " remaining, "
                  + (System.currentTimeMillis() - replaceLocalRefsStartMillis)
                  + " ms");
        }
        moveFailedNodes(
            localRefReplacement.failed,
            "ReplaceLocalRefs",
            activeNodes,
            failedNodes,
            nodesWithLocalRefs,
            nodesWithoutDcid);
      } else {
        break;
      }
      if (round == 0 || localRefReplacement.numUpdated > 0) {
        // First round, or a new local-ref got replaced, so we might be able to assign DCID.
        // For instance, with SVObs or Obs if we assign DCID to place node.
        long assignDcidsStartMillis = verbose ? System.currentTimeMillis() : 0L;
        dcidAssignment =
            assignDcids(activeNodes, nodesWithLocalRefs, nodesWithoutDcid, assignDcidsStartMillis);
        if (verbose) {
          logger.info(
              "DCID Assignment Round "
                  + (round + 1)
                  + " :: "
                  + dcidAssignment.numUpdated
                  + " assigned, "
                  + failedNodes.size()
                  + " failed, "
                  + dcidAssignment.needsWork.size()
                  + " remaining, "
                  + (System.currentTimeMillis() - assignDcidsStartMillis)
                  + " ms");
        }
        moveFailedNodes(
            dcidAssignment.failed,
            "AssignDcids",
            activeNodes,
            failedNodes,
            nodesWithLocalRefs,
            nodesWithoutDcid);
      } else {
        break;
      }
      round++;
    }

    // If there are entries in needsWork, then something is oddly broken. Likely it is a cycle of
    // local refs, and thus we are neither able to assign DCIDs nor replace local-refs.
    for (var kv : localRefReplacement.needsWork.entrySet()) {
      moveFailedNode(
          kv.getKey(),
          "ReplaceLocalRefs_Remaining",
          activeNodes,
          failedNodes,
          nodesWithLocalRefs,
          nodesWithoutDcid);
      var node = failedNodes.get(kv.getKey()).toBuilder();
      var userMessage =
          "Unable to replace a local reference :: ref: '"
              + kv.getValue()
              + "', node: '"
              + kv.getKey()
              + "'";
      logCtx.addEntry(
          Debug.Log.Level.LEVEL_ERROR,
          "Resolution_IrreplaceableLocalRef",
          userMessage,
          node.getLocationsList());
      node.setErrorMessage(userMessage);
      failedNodes.put(kv.getKey(), node.build());
    }
    for (var kv : dcidAssignment.needsWork.entrySet()) {
      moveFailedNode(
          kv.getKey(),
          "AssignDcids_Remaining",
          activeNodes,
          failedNodes,
          nodesWithLocalRefs,
          nodesWithoutDcid);
      var node = failedNodes.get(kv.getKey()).toBuilder();
      var userMessage =
          "Unable to assign DCID due to unresolved local reference :: ref: '"
              + kv.getValue()
              + "', node: '"
              + kv.getKey()
              + "'";
      logCtx.addEntry(
          Debug.Log.Level.LEVEL_ERROR,
          "Resolution_UnassignableNodeDcid",
          userMessage,
          node.getLocationsList());
      node.setErrorMessage(userMessage);
      failedNodes.put(kv.getKey(), node.build());
    }

    Mcf.McfGraph.Builder resolvedBuilder = Mcf.McfGraph.newBuilder();
    if (inputGraph.hasType()) {
      resolvedBuilder.setType(inputGraph.getType());
    }
    resolvedBuilder.putAllNodes(activeNodes);
    resolvedResult = resolvedBuilder.build();

    if (failedNodes.isEmpty()) {
      failedResult = Mcf.McfGraph.getDefaultInstance();
    } else {
      failedResult = Mcf.McfGraph.newBuilder().putAllNodes(failedNodes).build();
    }
  }

  // Result from one round of DCID assignment or local-ref replacement.
  private static class RoundResult {
    // The number of updates made (dcid assignments or local-ref replacements).
    public int numUpdated = 0;
    // These set of nodes failed. No point retrying them in future rounds.
    // NOTE: The site that added to failed should have updated the logCtx.
    public Set<String> failed = new HashSet<>();
    // These set of nodes need work in future rounds.
    // nodeId -> local-ref (without l: prefix)
    public Map<String, String> needsWork = new HashMap<>();
  }

  private enum AssignmentMode {
    STAT_VAR_OBS(true),
    LEGACY_POPULATION(true),
    LEGACY_OBSERVATION(true),
    OTHER(false);

    private final boolean allRefsMustBeResolved;

    AssignmentMode(boolean allRefsMustBeResolved) {
      this.allRefsMustBeResolved = allRefsMustBeResolved;
    }
  }

  private RoundResult assignDcids(
      LinkedHashMap<String, Mcf.McfGraph.PropertyValues> activeNodes,
      LinkedHashSet<String> nodesWithLocalRefs,
      LinkedHashSet<String> nodesWithoutDcid,
      long roundStartMillis)
      throws UnexpectedException {
    RoundResult roundResult = new RoundResult();
    if (nodesWithoutDcid.isEmpty()) {
      return roundResult;
    }

    Map<String, Mcf.McfGraph.PropertyValues> updatedNodes = new LinkedHashMap<>();
    List<String> assignedDcidNodes = new ArrayList<>();
    int totalNodes = nodesWithoutDcid.size();
    int processedNodes = 0;

    for (String nodeId : nodesWithoutDcid) {
      Mcf.McfGraph.PropertyValues snapshotNode = activeNodes.get(nodeId);

      // 0. If DCID exists move on to the next node.
      if (!McfUtil.getPropVal(snapshotNode, Vocabulary.DCID).isEmpty()) {
        assignedDcidNodes.add(nodeId);
        processedNodes++;
        logRoundProgress("DCID Assignment", processedNodes, totalNodes, roundStartMillis);
        continue;
      }

      // 1. Check if there are any unresolved refs.
      String unresolvedRef =
          nodesWithLocalRefs.contains(nodeId) ? findFirstUnresolvedLocalRef(snapshotNode) : "";

      // 2. Identify the type of node.
      AssignmentMode assignmentMode = getAssignmentMode(snapshotNode);

      // 3. If there are unresolved refs necessary for DCID generation, defer to next round.
      //
      // For svobs/pop/obs types we need all refs to be resolved to assign DCID.
      if (!unresolvedRef.isEmpty() && assignmentMode.allRefsMustBeResolved) {
        roundResult.needsWork.put(nodeId, unresolvedRef);
        processedNodes++;
        logRoundProgress("DCID Assignment", processedNodes, totalNodes, roundStartMillis);
        continue;
      }

      // 4. Attempt DCID generation.
      DcidGenerator.Result result = generateDcid(nodeId, snapshotNode, assignmentMode);
      Mcf.McfGraph.PropertyValues.Builder node = snapshotNode.toBuilder();
      if (!result.dcid.isEmpty()) {
        roundResult.numUpdated++;
        if (!result.keyString.isEmpty()) {
          node.putPvs(
              Vocabulary.KEY_STRING, McfUtil.newValues(Mcf.ValueType.TEXT, result.keyString));
        }
        node.putPvs(Vocabulary.DCID, McfUtil.newValues(Mcf.ValueType.TEXT, result.dcid));
        updatedNodes.put(nodeId, node.build());
        assignedDcidNodes.add(nodeId);
      } else {
        // This is not a node we can assign DCID. So move it to failed nodes.
        // TODO: propagate error from DcidGenerator and IDResolver library.
        String firstType = getFirstType(snapshotNode);
        String userMessage =
            "Failed to assign DCID :: type: '" + firstType + "', node: '" + nodeId + "'";
        logCtx.addEntry(
            Debug.Log.Level.LEVEL_ERROR,
            "Resolution_DcidAssignmentFailure_" + firstType,
            userMessage,
            node.getLocationsList());
        node.setErrorMessage(userMessage);
        updatedNodes.put(nodeId, node.build());
        roundResult.failed.add(nodeId);
      }
      processedNodes++;
      logRoundProgress("DCID Assignment", processedNodes, totalNodes, roundStartMillis);
    }

    activeNodes.putAll(updatedNodes);
    for (String assignedId : assignedDcidNodes) {
      nodesWithoutDcid.remove(assignedId);
    }
    return roundResult;
  }

  private RoundResult replaceLocalRefs(
      LinkedHashMap<String, Mcf.McfGraph.PropertyValues> activeNodes,
      LinkedHashMap<String, Mcf.McfGraph.PropertyValues> failedNodes,
      LinkedHashSet<String> nodesWithLocalRefs,
      long roundStartMillis) {
    RoundResult roundResult = new RoundResult();
    if (nodesWithLocalRefs.isEmpty()) {
      return roundResult;
    }

    Map<String, Mcf.McfGraph.PropertyValues> updatedNodes = new LinkedHashMap<>();
    List<String> clearedLocalRefNodes = new ArrayList<>();
    int totalNodes = nodesWithLocalRefs.size();
    int processedNodes = 0;

    for (String nodeId : nodesWithLocalRefs) {
      Mcf.McfGraph.PropertyValues snapshotNode = activeNodes.get(nodeId);
      Mcf.McfGraph.PropertyValues.Builder nodeBuilder = null;
      boolean nodeChanged = false;
      boolean stillHasLocalRef = false;

      // Iterate the immutable PVs map snapshot once (never calling getPvsMap() inside the loop).
      for (Map.Entry<String, Mcf.McfGraph.Values> pv : snapshotNode.getPvsMap().entrySet()) {
        String prop = pv.getKey();
        Mcf.McfGraph.Values vals = pv.getValue();
        int tvCount = vals.getTypedValuesCount();
        Mcf.McfGraph.Values.Builder valsBuilder = null;

        for (int i = 0; i < tvCount; i++) {
          Mcf.McfGraph.TypedValue tv = vals.getTypedValues(i);
          String localId = getLocalId(tv);
          if (localId.isEmpty()) continue;

          // This is a local ref.
          Mcf.McfGraph.PropertyValues targetNode = activeNodes.get(localId);
          if (targetNode != null) {
            // Check if it already has DCID assigned.
            String dcid = McfUtil.getPropVal(targetNode, Vocabulary.DCID);
            if (!dcid.isEmpty()) {
              roundResult.numUpdated++;
              if (nodeBuilder == null) {
                nodeBuilder = snapshotNode.toBuilder();
              }
              if (valsBuilder == null) {
                valsBuilder = vals.toBuilder();
              }
              Mcf.McfGraph.TypedValue.Builder tvb = valsBuilder.getTypedValuesBuilder(i);
              tvb.setValue(dcid);
              tvb.setType(Mcf.ValueType.RESOLVED_REF);
              nodeChanged = true;
            } else {
              // This could be waiting on the resolution of another ref, so defer to next round.
              roundResult.needsWork.put(nodeId, localId);
              stillHasLocalRef = true;
            }
          } else if (failedNodes.containsKey(localId)) {
            // This is a reference to a failed node. This node is doomed too.
            var userMessage =
                "Found a local ref to an unresolvable node :: ref: '"
                    + tv.getValue()
                    + "', property: '"
                    + prop
                    + "', node: '"
                    + nodeId
                    + "'";
            logCtx.addEntry(
                Debug.Log.Level.LEVEL_ERROR,
                "Resolution_ReferenceToFailedNode_" + prop,
                userMessage,
                snapshotNode.getLocationsList());
            if (nodeBuilder == null) {
              nodeBuilder = snapshotNode.toBuilder();
            }
            nodeBuilder.setErrorMessage(userMessage);
            roundResult.failed.add(nodeId);
            nodeChanged = true;
          } else {
            // This local ID is missing from the entire sub-graph. Mark it as orphan local-ref
            // and move it to failed nodes.
            var userMessage =
                "Found orphan local ref :: ref: '"
                    + tv.getValue()
                    + "', property: '"
                    + prop
                    + "', node: '"
                    + nodeId
                    + "'";
            logCtx.addEntry(
                Debug.Log.Level.LEVEL_ERROR,
                "Resolution_OrphanLocalReference_" + prop,
                userMessage,
                snapshotNode.getLocationsList());
            if (nodeBuilder == null) {
              nodeBuilder = snapshotNode.toBuilder();
            }
            nodeBuilder.setErrorMessage(userMessage);
            roundResult.failed.add(nodeId);
            nodeChanged = true;
          }
        }
        if (valsBuilder != null) {
          nodeBuilder.putPvs(prop, valsBuilder.build());
        }
      }

      if (nodeChanged) {
        updatedNodes.put(nodeId, nodeBuilder.build());
      }
      if (!stillHasLocalRef) {
        clearedLocalRefNodes.add(nodeId);
      }
      processedNodes++;
      logRoundProgress("LocalRef Replacement", processedNodes, totalNodes, roundStartMillis);
    }

    activeNodes.putAll(updatedNodes);
    for (String clearedId : clearedLocalRefNodes) {
      nodesWithLocalRefs.remove(clearedId);
    }
    return roundResult;
  }

  private String findFirstUnresolvedLocalRef(Mcf.McfGraph.PropertyValues node) {
    for (var pv : node.getPvsMap().entrySet()) {
      Mcf.McfGraph.Values vals = pv.getValue();
      for (int i = 0, n = vals.getTypedValuesCount(); i < n; i++) {
        String localId = getLocalId(vals.getTypedValues(i));
        if (!localId.isEmpty()) {
          return localId;
        }
      }
    }
    return "";
  }

  private static AssignmentMode getAssignmentMode(Mcf.McfGraph.PropertyValues node) {
    Mcf.McfGraph.Values vals = node.getPvsOrDefault(Vocabulary.TYPE_OF, null);
    if (vals == null) {
      return AssignmentMode.OTHER;
    }
    for (int i = 0, n = vals.getTypedValuesCount(); i < n; i++) {
      String type = McfUtil.stripNamespace(vals.getTypedValues(i).getValue());
      if (Vocabulary.isStatVarObs(type)) {
        return AssignmentMode.STAT_VAR_OBS;
      }
      if (Vocabulary.isPopulation(type)) {
        return AssignmentMode.LEGACY_POPULATION;
      }
      if (Vocabulary.isLegacyObservation(type)) {
        return AssignmentMode.LEGACY_OBSERVATION;
      }
    }
    return AssignmentMode.OTHER;
  }

  private static String getFirstType(Mcf.McfGraph.PropertyValues node) {
    Mcf.McfGraph.Values vals = node.getPvsOrDefault(Vocabulary.TYPE_OF, null);
    if (vals != null && vals.getTypedValuesCount() > 0) {
      return McfUtil.stripNamespace(vals.getTypedValues(0).getValue());
    }
    return "";
  }

  private DcidGenerator.Result generateDcid(
      String nodeId, Mcf.McfGraph.PropertyValues node, AssignmentMode assignmentMode)
      throws UnexpectedException {
    return switch (assignmentMode) {
      case STAT_VAR_OBS -> DcidGenerator.forStatVarObs(nodeId, node);
      case LEGACY_POPULATION -> DcidGenerator.forPopulation(nodeId, node);
      case LEGACY_OBSERVATION -> DcidGenerator.forObservation(nodeId, node);
      case OTHER -> {
        DcidGenerator.Result result = new DcidGenerator.Result();
        if (idResolver != null) {
          result.dcid = idResolver.resolveNode(nodeId, node);
        }
        yield result;
      }
    };
  }

  private void logRoundProgress(
      String phase, int processedNodes, int totalNodes, long roundStartMillis) {
    if (!verbose
        || processedNodes % ROUND_PROGRESS_LOG_INTERVAL != 0
        || processedNodes == totalNodes) {
      return;
    }
    logger.info(
        "{} progress: {}/{} nodes in {} ms",
        phase,
        processedNodes,
        totalNodes,
        System.currentTimeMillis() - roundStartMillis);
  }

  private void moveFailedNodes(
      Set<String> failedNodeIds,
      String context,
      LinkedHashMap<String, Mcf.McfGraph.PropertyValues> activeNodes,
      LinkedHashMap<String, Mcf.McfGraph.PropertyValues> failedNodes,
      LinkedHashSet<String> nodesWithLocalRefs,
      LinkedHashSet<String> nodesWithoutDcid) {
    for (String failedNode : failedNodeIds) {
      moveFailedNode(
          failedNode, context, activeNodes, failedNodes, nodesWithLocalRefs, nodesWithoutDcid);
    }
  }

  private void moveFailedNode(
      String failedNode,
      String context,
      LinkedHashMap<String, Mcf.McfGraph.PropertyValues> activeNodes,
      LinkedHashMap<String, Mcf.McfGraph.PropertyValues> failedNodes,
      LinkedHashSet<String> nodesWithLocalRefs,
      LinkedHashSet<String> nodesWithoutDcid) {
    Mcf.McfGraph.PropertyValues removed = activeNodes.remove(failedNode);
    if (removed == null) return;
    if (verbose) {
      logger.info(context + " :: failed node " + failedNode);
    }
    failedNodes.put(failedNode, removed);
    nodesWithLocalRefs.remove(failedNode);
    nodesWithoutDcid.remove(failedNode);
  }

  private static String getLocalId(Mcf.McfGraph.TypedValueOrBuilder tv) {
    if (tv.getType() == Mcf.ValueType.UNRESOLVED_REF) {
      String val = tv.getValue();
      if (val.startsWith(Vocabulary.INTERNAL_REF_PREFIX)) {
        return val.substring(Vocabulary.INTERNAL_REF_PREFIX.length());
      }
    }
    return "";
  }
}
