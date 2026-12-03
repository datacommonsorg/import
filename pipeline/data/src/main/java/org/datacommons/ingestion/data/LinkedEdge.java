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

import java.io.Serializable;
import java.util.Objects;
import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;

/**
 * Models a materialized transitive linked edge ({@code (predicate, ancestor, childType, child,
 * provenance)}).
 */
@DefaultCoder(AvroCoder.class)
public class LinkedEdge implements Serializable {

  private String predicate;
  private String ancestor;
  private String childType;
  private String child;
  private String provenance;

  // Default constructor for AvroCoder
  private LinkedEdge() {}

  // Private constructor to enforce use of Builder
  private LinkedEdge(Builder builder) {
    this.predicate = builder.predicate;
    this.ancestor = builder.ancestor;
    this.childType = builder.childType;
    this.child = builder.child;
    this.provenance = builder.provenance;
  }

  public static Builder builder() {
    return new Builder();
  }

  public String getPredicate() {
    return predicate;
  }

  public String getAncestor() {
    return ancestor;
  }

  public String getChildType() {
    return childType;
  }

  public String getChild() {
    return child;
  }

  public String getProvenance() {
    return provenance;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    LinkedEdge that = (LinkedEdge) o;
    return Objects.equals(predicate, that.predicate)
        && Objects.equals(ancestor, that.ancestor)
        && Objects.equals(childType, that.childType)
        && Objects.equals(child, that.child)
        && Objects.equals(provenance, that.provenance);
  }

  @Override
  public int hashCode() {
    return Objects.hash(predicate, ancestor, childType, child, provenance);
  }

  @Override
  public String toString() {
    return String.format(
        "LinkedEdge{predicate='%s', ancestor='%s', childType='%s', child='%s', provenance='%s'}",
        predicate, ancestor, childType, child, provenance);
  }

  public static class Builder {
    private String predicate = "";
    private String ancestor = "";
    private String childType = "";
    private String child = "";
    private String provenance = "";

    private Builder() {}

    public Builder predicate(String predicate) {
      this.predicate = predicate;
      return this;
    }

    public Builder ancestor(String ancestor) {
      this.ancestor = ancestor;
      return this;
    }

    public Builder childType(String childType) {
      this.childType = childType;
      return this;
    }

    public Builder child(String child) {
      this.child = child;
      return this;
    }

    public Builder provenance(String provenance) {
      this.provenance = provenance;
      return this;
    }

    public LinkedEdge build() {
      if (predicate == null || predicate.isEmpty()) {
        throw new IllegalArgumentException("predicate cannot be null or empty");
      }
      if (ancestor == null || ancestor.isEmpty()) {
        throw new IllegalArgumentException("ancestor cannot be null or empty");
      }
      if (childType == null || childType.isEmpty()) {
        throw new IllegalArgumentException("childType cannot be null or empty");
      }
      if (child == null || child.isEmpty()) {
        throw new IllegalArgumentException("child cannot be null or empty");
      }
      if (provenance == null || provenance.isEmpty()) {
        throw new IllegalArgumentException("provenance cannot be null or empty");
      }
      return new LinkedEdge(this);
    }
  }

  public static AvroCoder<LinkedEdge> getCoder() {
    return AvroCoder.of(LinkedEdge.class);
  }
}
