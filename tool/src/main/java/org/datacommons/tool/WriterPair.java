package org.datacommons.tool;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.util.Map;
import org.apache.commons.io.FilenameUtils;
import org.datacommons.proto.Mcf;

// Encloses a pair of large buffered output streams for success and corresponding failure types,
// creating each file lazily on demand when a write comes in and preserving platform default
// charset.
class WriterPair implements AutoCloseable {
  static final int OUTPUT_BUFFER_BYTES = 1024 * 1024; // 1 MB
  private static final int STREAM_FLUSH_CHAR_THRESHOLD = 64 * 1024;
  private static final Charset DEFAULT_CHARSET = Charset.defaultCharset();

  private final Args args;
  private final Args.OutputFileType successType;
  private final Args.OutputFileType failureType;
  private final File csvFile;
  private BufferedOutputStream successOut = null;
  private BufferedOutputStream failureOut = null;
  private final StringBuilder staging = new StringBuilder(STREAM_FLUSH_CHAR_THRESHOLD + 4096);

  public WriterPair(
      Args args, Args.OutputFileType successType, Args.OutputFileType failureType, File csvFile)
      throws IOException {
    this.args = args;
    this.successType = successType;
    this.failureType = failureType;
    this.csvFile = csvFile;
  }

  public void writeSuccess(Mcf.McfGraph g) throws IOException {
    writeSuccessGraph(g);
  }

  public void writeFailure(Mcf.McfGraph g) throws IOException {
    writeFailureGraph(g);
  }

  /** Streams a graph node-by-node to the success file without building a single giant String. */
  public void writeSuccessGraph(Mcf.McfGraph g) throws IOException {
    BufferedOutputStream out = getOrOpenSuccess();
    writeGraphStreaming(out, g);
  }

  /** Streams a graph node-by-node to the failure file without building a single giant String. */
  public void writeFailureGraph(Mcf.McfGraph g) throws IOException {
    BufferedOutputStream out = getOrOpenFailure();
    writeGraphStreaming(out, g);
  }

  /** Writes a single MCF node block to the success file. */
  public void writeSuccessNode(String sentinel, String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException {
    BufferedOutputStream out = getOrOpenSuccess();
    staging.setLength(0);
    McfTextWriter.appendNode(staging, sentinel, nodeId, node);
    flushStaging(out);
  }

  /** Writes a single MCF node block to the failure file. */
  public void writeFailureNode(String sentinel, String nodeId, Mcf.McfGraph.PropertyValues node)
      throws IOException {
    BufferedOutputStream out = getOrOpenFailure();
    staging.setLength(0);
    McfTextWriter.appendNode(staging, sentinel, nodeId, node);
    flushStaging(out);
  }

  /** Writes pre-serialized platform-charset MCF bytes directly to the success file. */
  public void writeSuccessBytes(byte[] buf, int len) throws IOException {
    if (len <= 0) {
      return;
    }
    getOrOpenSuccess().write(buf, 0, len);
  }

  /** Writes pre-serialized platform-charset MCF bytes directly to the failure file. */
  public void writeFailureBytes(byte[] buf, int len) throws IOException {
    if (len <= 0) {
      return;
    }
    getOrOpenFailure().write(buf, 0, len);
  }

  /** Ensures the success output file is opened/created (used for NONE mode empty-row parity). */
  public void ensureSuccessOpened() throws IOException {
    getOrOpenSuccess();
  }

  private void writeGraphStreaming(BufferedOutputStream out, Mcf.McfGraph g) throws IOException {
    if (g.getNodesCount() == 0) {
      return;
    }
    String sentinel = McfTextWriter.sentinelFor(g.getType());
    staging.setLength(0);
    for (Map.Entry<String, Mcf.McfGraph.PropertyValues> entry : g.getNodesMap().entrySet()) {
      McfTextWriter.appendNode(staging, sentinel, entry.getKey(), entry.getValue());
      if (staging.length() >= STREAM_FLUSH_CHAR_THRESHOLD) {
        flushStaging(out);
      }
    }
    if (staging.length() > 0) {
      flushStaging(out);
    }
  }

  private void flushStaging(BufferedOutputStream out) throws IOException {
    byte[] bytes = staging.toString().getBytes(DEFAULT_CHARSET);
    out.write(bytes, 0, bytes.length);
    staging.setLength(0);
  }

  private BufferedOutputStream getOrOpenSuccess() throws IOException {
    if (successOut == null) {
      successOut = newOutputStream(successType);
    }
    return successOut;
  }

  private BufferedOutputStream getOrOpenFailure() throws IOException {
    if (failureOut == null) {
      failureOut = newOutputStream(failureType);
    }
    return failureOut;
  }

  @Override
  public void close() throws IOException {
    IOException first = null;
    if (failureOut != null) {
      try {
        failureOut.close();
      } catch (IOException e) {
        first = e;
      } finally {
        failureOut = null;
      }
    }
    if (successOut != null) {
      try {
        successOut.close();
      } catch (IOException e) {
        if (first == null) {
          first = e;
        } else {
          first.addSuppressed(e);
        }
      } finally {
        successOut = null;
      }
    }
    if (first != null) {
      throw first;
    }
  }

  private BufferedOutputStream newOutputStream(Args.OutputFileType type) throws IOException {
    String filePath = args.outputFiles.get(type).toString();
    if (csvFile != null) {
      String fileSuffix = FilenameUtils.removeExtension(csvFile.getName()) + ".mcf";
      filePath = FilenameUtils.removeExtension(filePath) + "_" + fileSuffix;
    }
    return new BufferedOutputStream(new FileOutputStream(filePath), OUTPUT_BUFFER_BYTES);
  }
}
