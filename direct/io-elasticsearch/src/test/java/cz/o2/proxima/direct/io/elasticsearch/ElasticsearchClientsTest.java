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

import static cz.o2.proxima.direct.io.elasticsearch.ElasticsearchClients.buildAuthorizationHeader;
import static cz.o2.proxima.direct.io.elasticsearch.ElasticsearchClients.parseHosts;
import static org.junit.jupiter.api.Assertions.*;

import cz.o2.proxima.direct.io.elasticsearch.ElasticsearchClients.Configuration;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ElasticsearchClientsTest {

  @Test
  void testCreateHttpClient() {
    HttpClient http =
        ElasticsearchClients.createHttpClient(
            Configuration.builder().hostnames("host").build(), null);
    assertNotNull(http);
    assertEquals(HttpClient.Version.HTTP_1_1, http.version());

    HttpClient https =
        ElasticsearchClients.createHttpClient(
            Configuration.builder().scheme("https").hostnames("host").build(), null);
    assertNotNull(https);
    assertEquals(HttpClient.Version.HTTP_1_1, https.version());
  }

  @Test
  void testParseHosts() {
    List<URI> hosts = parseHosts("example.com:9093, example2.com ", "http");
    assertEquals(2, hosts.size());
    assertEquals(URI.create("http://example.com:9093"), hosts.get(0));
    assertEquals(URI.create("http://example2.com:9200"), hosts.get(1));

    List<URI> httpsHosts = parseHosts("es1.internal:9243", "HTTPS");
    assertEquals(List.of(URI.create("https://es1.internal:9243")), httpsHosts);

    assertThrows(
        IllegalArgumentException.class, () -> parseHosts("example.com:9093,invalid:host", "http"));
    assertThrows(IllegalArgumentException.class, () -> parseHosts("", "http"));
    assertThrows(IllegalArgumentException.class, () -> parseHosts("example.com,,host2", "http"));
    assertThrows(IllegalArgumentException.class, () -> parseHosts("a:b:c", "http"));
    assertThrows(IllegalArgumentException.class, () -> parseHosts(":9200", "http"));
    assertThrows(IllegalArgumentException.class, () -> parseHosts("host:0", "http"));
    assertThrows(IllegalArgumentException.class, () -> parseHosts("host:70000", "http"));
    assertThrows(IllegalArgumentException.class, () -> parseHosts("host:9200", "ftp"));
  }

  @Test
  void testBuildAuthorizationHeader() {
    assertEquals(Optional.empty(), buildAuthorizationHeader(Configuration.builder().build()));

    Optional<String> basic =
        buildAuthorizationHeader(
            Configuration.builder().username("elastic").password("s3cr3t").build());
    String expectedBasic =
        "Basic "
            + Base64.getEncoder().encodeToString("elastic:s3cr3t".getBytes(StandardCharsets.UTF_8));
    assertEquals(Optional.of(expectedBasic), basic);

    assertEquals(
        Optional.of("ApiKey my-encoded-api-key"),
        buildAuthorizationHeader(Configuration.builder().apiKey("my-encoded-api-key").build()));

    assertEquals(
        Optional.of("Bearer my-jwt-token"),
        buildAuthorizationHeader(Configuration.builder().bearerToken("my-jwt-token").build()));

    // Partial basic auth rejected
    assertThrows(
        IllegalArgumentException.class,
        () -> buildAuthorizationHeader(Configuration.builder().username("elastic").build()));
    assertThrows(
        IllegalArgumentException.class,
        () -> buildAuthorizationHeader(Configuration.builder().password("secret").build()));

    // Multiple auth mechanisms rejected
    assertThrows(
        IllegalArgumentException.class,
        () ->
            buildAuthorizationHeader(
                Configuration.builder()
                    .username("elastic")
                    .password("secret")
                    .apiKey("key")
                    .build()));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            buildAuthorizationHeader(
                Configuration.builder().apiKey("key").bearerToken("token").build()));
  }

  @Test
  void testCreateSslContextDefaultsAndErrors(@TempDir Path tempDir) throws IOException {
    // Default SSLContext works
    assertNotNull(
        ElasticsearchClients.createSslContext(Configuration.builder().scheme("https").build()));

    // Missing keystore file
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ElasticsearchClients.createSslContext(
                Configuration.builder()
                    .scheme("https")
                    .keystorePath(tempDir.resolve("missing.p12").toString())
                    .build()));

    // Corrupt keystore file
    Path invalidFile = tempDir.resolve("invalid.p12");
    Files.writeString(invalidFile, "not a keystore");
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ElasticsearchClients.createSslContext(
                Configuration.builder()
                    .scheme("https")
                    .keystorePath(invalidFile.toString())
                    .build()));

    // Corrupt truststore file
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ElasticsearchClients.createSslContext(
                Configuration.builder()
                    .scheme("https")
                    .truststorePath(invalidFile.toString())
                    .build()));

    // Missing PEM CA cert file
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ElasticsearchClients.createSslContext(
                Configuration.builder()
                    .scheme("https")
                    .caCertPath(tempDir.resolve("missing.crt").toString())
                    .build()));

    // Empty PEM CA cert file
    Path emptyPem = tempDir.resolve("empty.crt");
    Files.writeString(emptyPem, "");
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ElasticsearchClients.createSslContext(
                Configuration.builder().scheme("https").caCertPath(emptyPem.toString()).build()));

    // Invalid PEM CA cert file
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ElasticsearchClients.createSslContext(
                Configuration.builder()
                    .scheme("https")
                    .caCertPath(invalidFile.toString())
                    .build()));

    // Both truststore and caCert rejected
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ElasticsearchClients.createSslContext(
                Configuration.builder()
                    .scheme("https")
                    .truststorePath(invalidFile.toString())
                    .caCertPath(emptyPem.toString())
                    .build()));
  }

  @Test
  void testCreateSslContextWithValidKeystoreTruststoreAndPemCa(@TempDir Path tempDir)
      throws Exception {
    TlsTestMaterials tls = TlsTestMaterials.generate(tempDir);

    assertNotNull(
        ElasticsearchClients.createSslContext(
            Configuration.builder()
                .scheme("https")
                .caCertPath(tls.serverCaPem.toString())
                .build()));

    assertNotNull(
        ElasticsearchClients.createSslContext(
            Configuration.builder()
                .scheme("https")
                .keystoreType("PKCS12")
                .keystorePath(tls.clientKeystore.toString())
                .keystorePassword(TlsTestMaterials.PASSWORD)
                .truststoreType("PKCS12")
                .truststorePath(tls.clientTruststore.toString())
                .truststorePassword(TlsTestMaterials.PASSWORD)
                .build()));
  }

  /** Helper generating real PKCS12 keystores, truststores, and PEM certs via JDK keytool. */
  static final class TlsTestMaterials {
    static final String PASSWORD = "changeit";

    final Path serverKeystore;
    final Path serverCaPem;
    final Path clientKeystore;
    final Path clientCertPem;
    final Path clientTruststore;
    final Path serverTruststore;

    private TlsTestMaterials(
        Path serverKeystore,
        Path serverCaPem,
        Path clientKeystore,
        Path clientCertPem,
        Path clientTruststore,
        Path serverTruststore) {
      this.serverKeystore = serverKeystore;
      this.serverCaPem = serverCaPem;
      this.clientKeystore = clientKeystore;
      this.clientCertPem = clientCertPem;
      this.clientTruststore = clientTruststore;
      this.serverTruststore = serverTruststore;
    }

    static TlsTestMaterials generate(Path dir) throws Exception {
      Path serverKs = dir.resolve("server.p12");
      Path serverPem = dir.resolve("server-ca.crt");
      Path clientKs = dir.resolve("client.p12");
      Path clientPem = dir.resolve("client.crt");
      Path clientTs = dir.resolve("client-trust.p12");
      Path serverTs = dir.resolve("server-trust.p12");

      runKeytool(
          "-genkeypair",
          "-alias",
          "server",
          "-keyalg",
          "RSA",
          "-keysize",
          "2048",
          "-validity",
          "2",
          "-dname",
          "CN=localhost",
          "-ext",
          "SAN=DNS:localhost,IP:127.0.0.1",
          "-storetype",
          "PKCS12",
          "-keystore",
          serverKs.toString(),
          "-storepass",
          PASSWORD);
      runKeytool(
          "-exportcert",
          "-rfc",
          "-alias",
          "server",
          "-keystore",
          serverKs.toString(),
          "-storepass",
          PASSWORD,
          "-file",
          serverPem.toString());
      runKeytool(
          "-importcert",
          "-noprompt",
          "-alias",
          "server",
          "-file",
          serverPem.toString(),
          "-storetype",
          "PKCS12",
          "-keystore",
          clientTs.toString(),
          "-storepass",
          PASSWORD);

      runKeytool(
          "-genkeypair",
          "-alias",
          "client",
          "-keyalg",
          "RSA",
          "-keysize",
          "2048",
          "-validity",
          "2",
          "-dname",
          "CN=proxima-client",
          "-storetype",
          "PKCS12",
          "-keystore",
          clientKs.toString(),
          "-storepass",
          PASSWORD);
      runKeytool(
          "-exportcert",
          "-rfc",
          "-alias",
          "client",
          "-keystore",
          clientKs.toString(),
          "-storepass",
          PASSWORD,
          "-file",
          clientPem.toString());
      runKeytool(
          "-importcert",
          "-noprompt",
          "-alias",
          "client",
          "-file",
          clientPem.toString(),
          "-storetype",
          "PKCS12",
          "-keystore",
          serverTs.toString(),
          "-storepass",
          PASSWORD);

      return new TlsTestMaterials(serverKs, serverPem, clientKs, clientPem, clientTs, serverTs);
    }

    private static void runKeytool(String... args) throws Exception {
      String keytoolBin = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
      String[] cmd = new String[args.length + 1];
      cmd[0] = keytoolBin;
      System.arraycopy(args, 0, cmd, 1, args.length);
      Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).start();
      String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      int code = proc.waitFor();
      if (code != 0) {
        throw new IllegalStateException("keytool failed (exit " + code + "): " + output);
      }
    }
  }
}
