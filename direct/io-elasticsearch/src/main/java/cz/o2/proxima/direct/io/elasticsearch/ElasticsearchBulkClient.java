/*
 * Copyright 2017-2026 O2 Czech Republic, a.s.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package cz.o2.proxima.direct.io.elasticsearch;

import cz.o2.proxima.internal.com.google.common.annotations.VisibleForTesting;
import cz.o2.proxima.internal.com.google.common.base.Preconditions;
import cz.o2.proxima.internal.com.google.gson.JsonArray;
import cz.o2.proxima.internal.com.google.gson.JsonElement;
import cz.o2.proxima.internal.com.google.gson.JsonObject;
import cz.o2.proxima.internal.com.google.gson.JsonParseException;
import cz.o2.proxima.internal.com.google.gson.JsonParser;
import jakarta.annotation.Nullable;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

/**
 * Lightweight version-agnostic HTTP {@code _bulk} NDJSON client compatible with Elasticsearch 7.x,
 * 8.x, and 9.x.
 */
@Slf4j
class ElasticsearchBulkClient implements Closeable {

  static final String CONTENT_TYPE_NDJSON = "application/x-ndjson";
  static final String ACCEPT_JSON = "application/json";
  private static final int MAX_ERROR_BODY_LENGTH = 512;
  private static final int MAX_REPORTED_ITEM_ERRORS = 5;

  /** Sleep abstraction for deterministic retry backoff testing. */
  @VisibleForTesting
  @FunctionalInterface
  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  /** Exception thrown when an Elasticsearch {@code _bulk} request fails permanently. */
  static class ElasticsearchBulkException extends IOException {
    private static final long serialVersionUID = 1L;

    ElasticsearchBulkException(String message) {
      super(message);
    }

    ElasticsearchBulkException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /** Pre-serialized single action within an NDJSON {@code _bulk} request. */
  static final class BulkAction {

    enum Kind {
      INDEX("index"),
      CREATE("create"),
      DELETE("delete");

      @Getter private final String wireName;

      Kind(String wireName) {
        this.wireName = wireName;
      }
    }

    @Getter private final Kind kind;
    @Getter private final String index;
    @Getter private final @Nullable String id;
    @Getter private final @Nullable String documentJson;
    private final byte[] ndjsonBytes;

    private BulkAction(
        Kind kind,
        String index,
        @Nullable String id,
        @Nullable String documentJson,
        String ndjson) {
      this.kind = kind;
      this.index = index;
      this.id = id;
      this.documentJson = documentJson;
      this.ndjsonBytes = ndjson.getBytes(StandardCharsets.UTF_8);
    }

    static BulkAction index(String index, @Nullable String id, String json) {
      return writeAction(Kind.INDEX, index, id, json);
    }

    static BulkAction create(String index, @Nullable String id, String json) {
      return writeAction(Kind.CREATE, index, id, json);
    }

    static BulkAction delete(String index, String id) {
      Preconditions.checkArgument(
          id != null && !id.isEmpty(), "Document id must not be null or empty for delete");
      String headerLine = buildActionHeader(Kind.DELETE, index, id);
      return new BulkAction(Kind.DELETE, index, id, null, headerLine + "\n");
    }

    private static BulkAction writeAction(
        Kind kind, String index, @Nullable String id, String json) {
      String singleLineJson = normalizeSingleLineJson(json);
      String headerLine = buildActionHeader(kind, index, id);
      String ndjson = headerLine + "\n" + singleLineJson + "\n";
      return new BulkAction(kind, index, id, singleLineJson, ndjson);
    }

    private static String buildActionHeader(Kind kind, String index, @Nullable String id) {
      JsonObject meta = new JsonObject();
      meta.addProperty("_index", index);
      if (id != null && !id.isEmpty()) {
        meta.addProperty("_id", id);
      }
      JsonObject action = new JsonObject();
      action.add(kind.getWireName(), meta);
      return action.toString();
    }

    @VisibleForTesting
    static String normalizeSingleLineJson(String json) {
      Preconditions.checkArgument(
          json != null && !json.trim().isEmpty(), "Document JSON must not be null or empty");
      if (json.indexOf('\n') < 0 && json.indexOf('\r') < 0) {
        return json;
      }
      try {
        return JsonParser.parseString(json).toString();
      } catch (JsonParseException e) {
        throw new IllegalArgumentException("Invalid multi-line JSON document", e);
      }
    }

    int getByteSize() {
      return ndjsonBytes.length;
    }

    void writeTo(ByteArrayOutputStream out) {
      out.write(ndjsonBytes, 0, ndjsonBytes.length);
    }

    @VisibleForTesting
    String asNdjson() {
      return new String(ndjsonBytes, StandardCharsets.UTF_8);
    }
  }

  private final List<URI> bulkEndpoints;
  private final @Nullable String authorizationHeader;
  private final HttpClient httpClient;
  private final @Nullable ExecutorService ownedHttpExecutor;
  private final Duration requestTimeout;
  private final int maxRetries;
  private final long retryInitialDelayMs;
  private final long retryMaxDelayMs;
  private final Sleeper sleeper;
  private final AtomicInteger nextHostIndex = new AtomicInteger();

  static ElasticsearchBulkClient create(
      ElasticsearchClients.Configuration config, String pipeline) {
    AtomicInteger threadNum = new AtomicInteger();
    ExecutorService httpExecutor =
        Executors.newCachedThreadPool(
            r -> {
              Thread t = new Thread(r, "es-http-client-" + threadNum.incrementAndGet());
              t.setDaemon(true);
              return t;
            });
    try {
      HttpClient client = ElasticsearchClients.createHttpClient(config, httpExecutor);
      return new ElasticsearchBulkClient(config, pipeline, client, httpExecutor, Thread::sleep);
    } catch (RuntimeException e) {
      httpExecutor.shutdownNow();
      throw e;
    }
  }

  @VisibleForTesting
  ElasticsearchBulkClient(
      ElasticsearchClients.Configuration config,
      String pipeline,
      HttpClient httpClient,
      @Nullable ExecutorService ownedHttpExecutor,
      Sleeper sleeper) {
    List<URI> baseHosts =
        ElasticsearchClients.parseHosts(config.getHostnames(), config.getScheme());
    String bulkPath = buildBulkPath(pipeline);
    this.bulkEndpoints =
        baseHosts.stream()
            .map(host -> URI.create(host.toString() + bulkPath))
            .collect(Collectors.toList());
    this.authorizationHeader = ElasticsearchClients.buildAuthorizationHeader(config).orElse(null);
    this.httpClient = httpClient;
    this.ownedHttpExecutor = ownedHttpExecutor;
    this.requestTimeout = Duration.ofMillis(config.getSocketTimeoutMs());
    this.maxRetries = config.getMaxRetries();
    this.retryInitialDelayMs = config.getRetryInitialDelayMs();
    this.retryMaxDelayMs = config.getRetryMaxDelayMs();
    this.sleeper = sleeper;
  }

  private static String buildBulkPath(@Nullable String pipeline) {
    if (pipeline == null || pipeline.isEmpty()) {
      return "/_bulk";
    }
    return "/_bulk?pipeline=" + URLEncoder.encode(pipeline, StandardCharsets.UTF_8);
  }

  void executeBulk(List<BulkAction> actions) throws IOException {
    if (actions.isEmpty()) {
      return;
    }

    List<BulkAction> remaining = actions;
    int hostStart = Math.floorMod(nextHostIndex.getAndIncrement(), bulkEndpoints.size());
    for (int attempt = 0; ; attempt++) {
      URI endpoint = bulkEndpoints.get((hostStart + attempt) % bulkEndpoints.size());
      remaining = executeBulkAttempt(endpoint, remaining, attempt);
      if (remaining.isEmpty()) {
        return;
      }
      backoff(attempt);
    }
  }

  private List<BulkAction> executeBulkAttempt(URI endpoint, List<BulkAction> actions, int attempt)
      throws ElasticsearchBulkException {
    HttpResponse<String> response = sendRequest(endpoint, actions, attempt);
    if (response == null) {
      return actions;
    }

    int status = response.statusCode();
    String body = response.body() == null ? "" : response.body();
    if (isRetryableStatus(status)) {
      return handleRetryableHttpStatus(endpoint, actions, status, body, attempt);
    }
    if (status < 200 || status >= 300) {
      throw new ElasticsearchBulkException(
          "Bulk request to " + endpoint + " failed with HTTP " + status + ": " + truncate(body));
    }
    return handleBulkResponse(endpoint, body, actions, attempt);
  }

  private @Nullable HttpResponse<String> sendRequest(
      URI endpoint, List<BulkAction> actions, int attempt) throws ElasticsearchBulkException {
    HttpRequest request = buildRequest(endpoint, encodePayload(actions));
    try {
      return httpClient.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ElasticsearchBulkException("Bulk request to " + endpoint + " was interrupted", e);
    } catch (IOException e) {
      if (attempt < maxRetries) {
        log.warn(
            "Bulk request to {} failed on attempt {}/{}: {}",
            endpoint,
            attempt + 1,
            maxRetries + 1,
            e.getMessage());
        return null;
      }
      throw new ElasticsearchBulkException(
          "Bulk request failed after " + (attempt + 1) + " attempts (last host: " + endpoint + ")",
          e);
    }
  }

  private List<BulkAction> handleRetryableHttpStatus(
      URI endpoint, List<BulkAction> actions, int status, String body, int attempt)
      throws ElasticsearchBulkException {
    if (attempt < maxRetries) {
      log.warn(
          "Bulk request to {} returned HTTP {} on attempt {}/{}; retrying",
          endpoint,
          status,
          attempt + 1,
          maxRetries + 1);
      return actions;
    }
    throw new ElasticsearchBulkException(
        "Bulk request to "
            + endpoint
            + " failed with HTTP "
            + status
            + " after "
            + (attempt + 1)
            + " attempts: "
            + truncate(body));
  }

  private List<BulkAction> handleBulkResponse(
      URI endpoint, String body, List<BulkAction> sentActions, int attempt)
      throws ElasticsearchBulkException {
    List<BulkAction> retryableItems = parseAndCheckResponse(body, sentActions);
    if (retryableItems.isEmpty()) {
      return List.of();
    }
    if (attempt < maxRetries) {
      log.warn(
          "Bulk response from {} had {} retryable item failure(s) on attempt {}/{}; retrying failed items",
          endpoint,
          retryableItems.size(),
          attempt + 1,
          maxRetries + 1);
      return retryableItems;
    }
    throw new ElasticsearchBulkException(
        "Bulk request had "
            + retryableItems.size()
            + " retryable item failure(s) remaining after "
            + (attempt + 1)
            + " attempts: "
            + truncate(body));
  }

  private HttpRequest buildRequest(URI endpoint, byte[] payload) {
    HttpRequest.Builder builder =
        HttpRequest.newBuilder(endpoint)
            .timeout(requestTimeout)
            .header("Content-Type", CONTENT_TYPE_NDJSON)
            .header("Accept", ACCEPT_JSON)
            .POST(HttpRequest.BodyPublishers.ofByteArray(payload));
    if (authorizationHeader != null) {
      builder.header("Authorization", authorizationHeader);
    }
    return builder.build();
  }

  private static byte[] encodePayload(List<BulkAction> actions) {
    int totalBytes = 0;
    for (BulkAction action : actions) {
      totalBytes += action.getByteSize();
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream(totalBytes);
    for (BulkAction action : actions) {
      action.writeTo(out);
    }
    return out.toByteArray();
  }

  private List<BulkAction> parseAndCheckResponse(String body, List<BulkAction> sentActions)
      throws ElasticsearchBulkException {
    JsonObject root = parseResponseObject(body);
    if (!hasBulkErrors(root)) {
      return List.of();
    }

    List<BulkAction> retryableActions = new ArrayList<>();
    List<String> permanentErrors = new ArrayList<>();
    collectItemFailures(root, sentActions, retryableActions, permanentErrors);

    if (!permanentErrors.isEmpty()) {
      String summary =
          permanentErrors.stream()
              .limit(MAX_REPORTED_ITEM_ERRORS)
              .collect(Collectors.joining("; "));
      throw new ElasticsearchBulkException(
          "Bulk request failed with "
              + permanentErrors.size()
              + " permanent item error(s): "
              + summary);
    }

    if (!retryableActions.isEmpty()) {
      return retryableActions;
    }

    throw new ElasticsearchBulkException(
        "Elasticsearch bulk response reported errors=true without item error details: "
            + truncate(body));
  }

  private static JsonObject parseResponseObject(String body) throws ElasticsearchBulkException {
    try {
      JsonElement parsed = JsonParser.parseString(body);
      if (!parsed.isJsonObject()) {
        throw new ElasticsearchBulkException(
            "Unexpected non-object Elasticsearch bulk response: " + truncate(body));
      }
      return parsed.getAsJsonObject();
    } catch (JsonParseException e) {
      throw new ElasticsearchBulkException(
          "Failed to parse Elasticsearch bulk response: " + truncate(body), e);
    }
  }

  private static boolean hasBulkErrors(JsonObject root) {
    return root.has("errors") && root.get("errors").getAsBoolean();
  }

  private static void collectItemFailures(
      JsonObject root,
      List<BulkAction> sentActions,
      List<BulkAction> retryableActions,
      List<String> permanentErrors) {
    JsonElement itemsEl = root.get("items");
    if (itemsEl == null || !itemsEl.isJsonArray()) {
      return;
    }
    JsonArray items = itemsEl.getAsJsonArray();
    for (int i = 0; i < items.size(); i++) {
      inspectBulkItem(items.get(i), i, sentActions, retryableActions, permanentErrors);
    }
  }

  private static void inspectBulkItem(
      JsonElement itemEl,
      int index,
      List<BulkAction> sentActions,
      List<BulkAction> retryableActions,
      List<String> permanentErrors) {
    if (!itemEl.isJsonObject()) {
      return;
    }
    JsonObject opObj = extractOperationResult(itemEl.getAsJsonObject());
    if (opObj == null || !opObj.has("error")) {
      return;
    }
    int itemStatus = opObj.has("status") ? opObj.get("status").getAsInt() : 0;
    if (isRetryableStatus(itemStatus) && index < sentActions.size()) {
      retryableActions.add(sentActions.get(index));
    } else {
      permanentErrors.add(formatItemError(opObj, itemStatus));
    }
  }

  private static @Nullable JsonObject extractOperationResult(JsonObject item) {
    for (Map.Entry<String, JsonElement> entry : item.entrySet()) {
      if (entry.getValue().isJsonObject()) {
        return entry.getValue().getAsJsonObject();
      }
    }
    return null;
  }

  private static String formatItemError(JsonObject opObj, int status) {
    String id = opObj.has("_id") ? opObj.get("_id").getAsString() : "<unknown>";
    JsonElement errorEl = opObj.get("error");
    final String detail;
    if (errorEl.isJsonObject()) {
      JsonObject errObj = errorEl.getAsJsonObject();
      String type = errObj.has("type") ? errObj.get("type").getAsString() : "unknown";
      String reason = errObj.has("reason") ? errObj.get("reason").getAsString() : errObj.toString();
      detail = type + ": " + reason;
    } else {
      detail = errorEl.toString();
    }
    return "[id=" + id + ", status=" + status + ", error=" + detail + "]";
  }

  @VisibleForTesting
  static boolean isRetryableStatus(int status) {
    return status == 429 || status == 502 || status == 503 || status == 504;
  }

  private void backoff(int attempt) throws ElasticsearchBulkException {
    long delayMs = computeBackoffMs(attempt);
    if (delayMs <= 0) {
      return;
    }
    try {
      sleeper.sleep(delayMs);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ElasticsearchBulkException("Interrupted during Elasticsearch retry backoff", e);
    }
  }

  @VisibleForTesting
  long computeBackoffMs(int attempt) {
    if (retryInitialDelayMs <= 0) {
      return 0;
    }
    int shift = Math.min(attempt, 30);
    long candidate = retryInitialDelayMs << shift;
    if (candidate < 0) {
      return retryMaxDelayMs;
    }
    return Math.min(retryMaxDelayMs, candidate);
  }

  private static String truncate(String body) {
    if (body.length() <= MAX_ERROR_BODY_LENGTH) {
      return body;
    }
    return body.substring(0, MAX_ERROR_BODY_LENGTH) + "...(truncated)";
  }

  @VisibleForTesting
  List<URI> getBulkEndpoints() {
    return bulkEndpoints;
  }

  @Override
  public void close() {
    if (ownedHttpExecutor != null) {
      ownedHttpExecutor.shutdown();
    }
  }
}
