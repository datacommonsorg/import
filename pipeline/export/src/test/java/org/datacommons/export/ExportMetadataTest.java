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

package org.datacommons.export;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Guardrail tests verifying {@code export-metadata.json} parity with {@link
 * SpannerExporterMain.Options}.
 */
@RunWith(JUnit4.class)
public class ExportMetadataTest {

  private static Path resolveMetadataFile() {
    Path localPath = Paths.get("export-metadata.json");
    if (Files.exists(localPath)) {
      return localPath;
    }
    Path fromRootPath = Paths.get("pipeline", "export", "export-metadata.json");
    if (Files.exists(fromRootPath)) {
      return fromRootPath;
    }
    throw new IllegalStateException("Could not locate export-metadata.json");
  }

  private static Map<String, JsonNode> parseMetadataParameters() throws IOException {
    JsonNode root =
        TableExportSummary.objectMapper().readTree(Files.readString(resolveMetadataFile()));
    Map<String, JsonNode> paramMap = new HashMap<>();
    for (JsonNode param : root.get("parameters")) {
      paramMap.put(param.get("name").asText(), param);
    }
    return paramMap;
  }

  private static Set<String> extractDeclaredOptionNames(Class<?> iface) {
    Set<String> optionNames = new TreeSet<>();
    for (Method method : iface.getDeclaredMethods()) {
      String name = method.getName();
      if (name.startsWith("get")
          && name.length() > 3
          && method.getParameterCount() == 0
          && !Void.TYPE.equals(method.getReturnType())) {
        String prop = name.substring(3);
        optionNames.add(Character.toLowerCase(prop.charAt(0)) + prop.substring(1));
      }
    }
    return optionNames;
  }

  private static boolean isOptional(JsonNode paramNode) {
    return paramNode.has("isOptional") && paramNode.get("isOptional").asBoolean();
  }

  @Test
  public void exportMetadata_strictlyMatchesSpannerExporterMainOptionsGetters() throws IOException {
    Set<String> javaOptions = extractDeclaredOptionNames(SpannerExporterMain.Options.class);
    Set<String> jsonParams = new TreeSet<>(parseMetadataParameters().keySet());

    assertEquals(7, javaOptions.size());
    assertEquals(javaOptions, jsonParams);
  }

  @Test
  public void exportMetadata_enforcesFiveRequiredAndTwoOptionalParameters() throws IOException {
    Map<String, JsonNode> params = parseMetadataParameters();
    for (String required :
        new String[] {
          "srcSpannerProjectId",
          "srcSpannerInstanceId",
          "srcSpannerDatabaseId",
          "snapshotTime",
          "destGcsPrefix"
        }) {
      JsonNode node = params.get(required);
      assertNotNull("Missing required parameter: " + required, node);
      assertFalse(required + " must be required", isOptional(node));
    }
    assertTrue("tables must be optional", isOptional(params.get("tables")));
    assertTrue("excludeTables must be optional", isOptional(params.get("excludeTables")));
  }

  @Test
  public void defaultOptions_initializeOptionalFiltersToEmptyStrings() {
    SpannerExporterMain.Options options =
        PipelineOptionsFactory.as(SpannerExporterMain.Options.class);

    assertEquals("", options.getTables());
    assertEquals("", options.getExcludeTables());
  }
}
