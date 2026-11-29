package org.datacommons.util;

import java.util.Map;

final class DcApiConfigs {
  static final String API_ROOT_ENV = "DC_API_ROOT";
  static final String API_KEY_ENV = "DC_API_KEY";
  static final String API_ROOT_PROP = "dc.import.apiRoot";
  static final String API_KEY_PROP = "dc.import.apiKey";

  private static final String DEFAULT_API_ROOT = "https://api.datacommons.org";
  private static volatile DcApiConfig configOverride = null;

  private DcApiConfigs() {}

  static DcApiConfig getConfig() {
    DcApiConfig override = configOverride;
    if (override != null) {
      return override;
    }
    String propRoot = System.getProperty(API_ROOT_PROP);
    String propKey = System.getProperty(API_KEY_PROP);
    if (propRoot != null || propKey != null) {
      Map<String, String> env = System.getenv();
      String root = propRoot != null ? propRoot : env.getOrDefault(API_ROOT_ENV, DEFAULT_API_ROOT);
      String key = propKey != null ? propKey : env.get(API_KEY_ENV);
      return new DcApiConfig(root, key);
    }
    return create(System.getenv());
  }

  static void setConfigOverrideForTest(DcApiConfig override) {
    configOverride = override;
  }

  static void clearConfigOverrideForTest() {
    configOverride = null;
  }

  static DcApiConfig create(Map<String, String> values) {
    return new DcApiConfig(
        values.getOrDefault(API_ROOT_ENV, DEFAULT_API_ROOT), values.get(API_KEY_ENV));
  }
}

final class DcApiConfig {
  private final String apiRoot;
  private final String apiKey;

  DcApiConfig(String apiRoot, String apiKey) {
    this.apiRoot = normalizeApiRoot(apiRoot);
    this.apiKey = apiKey == null ? "" : apiKey;
  }

  String apiRoot() {
    return apiRoot;
  }

  String apiKey() {
    return apiKey;
  }

  private static String normalizeApiRoot(String apiRoot) {
    if (apiRoot.endsWith("/")) {
      return apiRoot.substring(0, apiRoot.length() - 1);
    }
    return apiRoot;
  }
}
