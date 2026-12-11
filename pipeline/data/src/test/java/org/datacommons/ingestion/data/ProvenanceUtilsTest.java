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

package org.datacommons.ingestion.data;

import static org.junit.Assert.assertEquals;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link ProvenanceUtils}. */
@RunWith(JUnit4.class)
public class ProvenanceUtilsTest {

  @Test
  public void testGetProvenanceDcid() {
    assertEquals("dc/base/Place", ProvenanceUtils.getProvenanceDcid("Place", true));
    assertEquals("Place", ProvenanceUtils.getProvenanceDcid("Place", false));
  }

  @Test
  public void testGetGeneratedProvenanceDcid() {
    assertEquals(
        "dc/base/generated/Place", ProvenanceUtils.getGeneratedProvenanceDcid("Place", true));
    assertEquals("generated/Place", ProvenanceUtils.getGeneratedProvenanceDcid("Place", false));
  }

  @Test
  public void testToGeneratedProvenanceDcid_baseDc() {
    assertEquals(
        "dc/base/generated/Place", ProvenanceUtils.toGeneratedProvenanceDcid("Place", true));
    assertEquals(
        "dc/base/generated/Place",
        ProvenanceUtils.toGeneratedProvenanceDcid("dc/base/Place", true));
    assertEquals(
        "dc/base/generated/Place",
        ProvenanceUtils.toGeneratedProvenanceDcid("dc/base/generated/Place", true));
    assertEquals(
        "dc/base/generated/Place",
        ProvenanceUtils.toGeneratedProvenanceDcid("generated/Place", true));
  }

  @Test
  public void testToGeneratedProvenanceDcid_dcp() {
    assertEquals(
        "generated/CustomImport", ProvenanceUtils.toGeneratedProvenanceDcid("CustomImport", false));
    assertEquals(
        "generated/CustomImport",
        ProvenanceUtils.toGeneratedProvenanceDcid("generated/CustomImport", false));
  }
}
