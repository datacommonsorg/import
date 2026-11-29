// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.datacommons.tool;

import java.io.BufferedInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;

/**
 * Splits a UTF-8 {@code .mcf} file sequentially into bounded byte chunks strictly on valid {@code
 * Node:} block boundaries, tracking exact 1-based starting line numbers matching {@link
 * java.io.BufferedReader#readLine()} and {@link org.datacommons.util.McfParser}.
 */
final class McfChunkSplitter implements AutoCloseable {
  static final int DEFAULT_CHUNK_BYTES =
      Integer.getInteger("dc.import.mcfChunkBytes", 4 * 1024 * 1024);
  private static final int FILE_STREAM_BUFFER_BYTES = 256 * 1024;
  private static final int READ_BUF_BYTES = 64 * 1024;

  private final File mcfFile;
  private final String fileName;
  private final int targetChunkBytes;
  private InputStream in;
  private final byte[] readBuf = new byte[READ_BUF_BYTES];
  private int readPos = 0;
  private int readLen = 0;
  private boolean eof = false;

  // Pending line already read from the stream because it triggered a chunk split.
  private byte[] pendingLine;
  private int pendingLineLen;
  private long pendingLineNumber;
  private long nextLineNumber = 1L;

  // Reusable buffer for reading one line at a time.
  private final McfTextWriter.ChunkByteBuffer lineBuf = new McfTextWriter.ChunkByteBuffer(1024);

  static final class McfChunk {
    final int fileIndex;
    final long chunkSeq;
    final String fileName;
    final byte[] data;
    final int length;
    final long startingLineNumber;

    McfChunk(
        int fileIndex,
        long chunkSeq,
        String fileName,
        byte[] data,
        int length,
        long startingLineNumber) {
      this.fileIndex = fileIndex;
      this.chunkSeq = chunkSeq;
      this.fileName = fileName;
      this.data = data;
      this.length = length;
      this.startingLineNumber = startingLineNumber;
    }
  }

  McfChunkSplitter(File mcfFile, int targetChunkBytes) throws IOException {
    this.mcfFile = mcfFile;
    this.fileName = mcfFile.getName();
    this.targetChunkBytes = Math.max(1, targetChunkBytes);
    this.in = new BufferedInputStream(new FileInputStream(mcfFile), FILE_STREAM_BUFFER_BYTES);
  }

  /**
   * Returns the next chunk ending strictly before a valid {@code Node:} line (or at EOF), or {@code
   * null} when EOF is reached.
   */
  McfChunk nextChunk(int fileIndex, long chunkSeq) throws IOException {
    int initCap = Math.min(targetChunkBytes + 64 * 1024, 8 * 1024 * 1024);
    McfTextWriter.ChunkByteBuffer chunkBuf = null;
    long chunkStartLine = -1L;

    if (pendingLine != null) {
      chunkBuf = new McfTextWriter.ChunkByteBuffer(Math.max(1024, initCap));
      chunkStartLine = pendingLineNumber;
      chunkBuf.write(pendingLine, 0, pendingLineLen);
      pendingLine = null;
      pendingLineLen = 0;
    }

    while (true) {
      long thisLineNum = nextLineNumber;
      int lineLen = readNextLine();
      if (lineLen < 0) {
        break;
      }
      nextLineNumber++;

      byte[] lineBytes = lineBuf.rawBuf();
      if (chunkBuf == null) {
        chunkBuf = new McfTextWriter.ChunkByteBuffer(Math.max(1024, initCap));
        chunkStartLine = thisLineNum;
      } else if (chunkBuf.length() >= targetChunkBytes
          && isValidNodeStartLine(lineBytes, lineLen)) {
        // Save this Node: line for the next chunk and return the completed chunk.
        pendingLine = new byte[lineLen];
        System.arraycopy(lineBytes, 0, pendingLine, 0, lineLen);
        pendingLineLen = lineLen;
        pendingLineNumber = thisLineNum;
        return new McfChunk(
            fileIndex, chunkSeq, fileName, chunkBuf.rawBuf(), chunkBuf.length(), chunkStartLine);
      }

      chunkBuf.write(lineBytes, 0, lineLen);
    }

    if (chunkBuf == null || chunkBuf.length() == 0) {
      return null;
    }
    return new McfChunk(
        fileIndex, chunkSeq, fileName, chunkBuf.rawBuf(), chunkBuf.length(), chunkStartLine);
  }

  /**
   * Reads the next line (including its line terminator if present) into {@link #lineBuf}. Treats
   * LF, CRLF, and standalone CR identically to {@link java.io.BufferedReader#readLine()}. Returns
   * the byte length written to {@link #lineBuf}, or {@code -1} on EOF.
   */
  private int readNextLine() throws IOException {
    lineBuf.reset();
    if (!ensureBuffered()) {
      return -1;
    }
    while (true) {
      if (!ensureBuffered()) {
        break;
      }
      int start = readPos;
      while (readPos < readLen) {
        byte b = readBuf[readPos++];
        if (b == '\n') {
          lineBuf.write(readBuf, start, readPos - start);
          return lineBuf.length();
        }
        if (b == '\r') {
          lineBuf.write(readBuf, start, readPos - start);
          if (ensureBuffered() && readBuf[readPos] == '\n') {
            lineBuf.write('\n');
            readPos++;
          }
          return lineBuf.length();
        }
      }
      if (readPos > start) {
        lineBuf.write(readBuf, start, readPos - start);
      }
    }
    return lineBuf.length() > 0 ? lineBuf.length() : -1;
  }

  /**
   * Matches {@link org.datacommons.util.McfParser}'s exact rule for a {@code Node:} line that
   * begins a new entity block: trimmed LHS equals {@code "Node"}, and trimmed RHS contains no comma
   * and does not start with a double quote.
   */
  static boolean isValidNodeStartLine(byte[] buf, int len) {
    int start = 0;
    int end = len;
    // Match String.trim(): strip leading/trailing chars <= 0x20 (ASCII control + space).
    while (start < end && (buf[start] & 0xFF) <= ' ') {
      start++;
    }
    while (end > start && (buf[end - 1] & 0xFF) <= ' ') {
      end--;
    }
    int trimmedLen = end - start;
    // Must start with "Node" followed by optional <= ' ' whitespace and ':'.
    if (trimmedLen < 5) {
      return false;
    }
    if (buf[start] != 'N'
        || buf[start + 1] != 'o'
        || buf[start + 2] != 'd'
        || buf[start + 3] != 'e') {
      return false;
    }
    int pos = start + 4;
    while (pos < end && (buf[pos] & 0xFF) <= ' ') {
      pos++;
    }
    if (pos >= end || buf[pos] != ':') {
      return false;
    }
    // Trim RHS after ':'.
    int rhsStart = pos + 1;
    while (rhsStart < end && (buf[rhsStart] & 0xFF) <= ' ') {
      rhsStart++;
    }
    if (rhsStart >= end || buf[rhsStart] == '"') {
      return false;
    }
    for (int i = rhsStart; i < end; i++) {
      if (buf[i] == ',') {
        return false;
      }
    }
    return true;
  }

  private boolean ensureBuffered() throws IOException {
    if (readPos < readLen) {
      return true;
    }
    if (eof || in == null) {
      return false;
    }
    int n = in.read(readBuf, 0, readBuf.length);
    if (n <= 0) {
      eof = true;
      readPos = 0;
      readLen = 0;
      return false;
    }
    readPos = 0;
    readLen = n;
    return true;
  }

  File getMcfFile() {
    return mcfFile;
  }

  @Override
  public void close() throws IOException {
    if (in != null) {
      in.close();
      in = null;
    }
  }
}
