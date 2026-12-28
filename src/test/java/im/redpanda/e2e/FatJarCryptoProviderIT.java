package im.redpanda.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.policy.UpdateStatement;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The shipped fat jar carries the {@code AlgorithmProvider} registration (PLAN §2.3): {@code
 * Protocol23Suites} finds its one provider through {@code META-INF/services}, and the failsafe ITs
 * run against {@code target/classes} (see the e2e profile in {@code pom.xml}), so nothing else
 * notices an assembly that drops or overwrites the service file — the node would then fail on the
 * first handshake, not at build time.
 *
 * <p>The jar is opened with a class loader of its own whose parent is the platform class loader, so
 * no class of the test class path (target/classes, the dependency jars) can stand in for one of the
 * jar. The test code reaches the suites by reflection; tests are not imported by the architecture
 * rules.
 */
@Tag("pr")
class FatJarCryptoProviderIT {

  private static final String SERVICE_FILE =
      "META-INF/services/im.redpanda.crypto.AlgorithmProvider";
  private static final String PROVIDER = "im.redpanda.crypto.provider.bc.BcAlgorithmProvider";
  private static final String ACCESSOR = "im.redpanda.crypto.suite.Protocol23Suites";

  /** {@code package} runs before {@code integration-test}, so the assembly is there. */
  private static Path fatJar() {
    Path jar = Path.of(System.getProperty("basedir", "."), "target", "redpanda.jar");
    assertThat(jar).as("the assembly of the package phase").isRegularFile();
    return jar;
  }

  /** Headroom below the limit, so that a new dependency is noticed before it blocks releases. */
  private static final long MAX_JAR_BYTES = 38L * 1024 * 1024;

  @Test
  void theFatJarIsSmallEnoughToBeDistributedAsAnUpdate() throws IOException {
    long size = Files.size(fatJar());
    assertThat(size)
        .as(
            "update files above %d bytes (UpdateStatement.MAX_FILE_BYTES) cannot be distributed;"
                + " the jar is kept at or below %d bytes (38 MiB) to stay clear of that limit",
            UpdateStatement.MAX_FILE_BYTES, MAX_JAR_BYTES)
        .isLessThanOrEqualTo(MAX_JAR_BYTES);
  }

  @Test
  void theFatJarRegistersTheBouncyCastleProvider() throws IOException {
    try (JarFile jar = new JarFile(fatJar().toFile())) {
      JarEntry entry = jar.getJarEntry(SERVICE_FILE);
      assertThat(entry).as(SERVICE_FILE + " in the fat jar").isNotNull();
      String content;
      try (InputStream in = jar.getInputStream(entry)) {
        content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
      }
      assertThat(content.lines().map(String::strip))
          .filteredOn(line -> !line.isEmpty() && !line.startsWith("#"))
          .containsExactly(PROVIDER);
      assertThat(jar.getJarEntry(PROVIDER.replace('.', '/') + ".class"))
          .as("the provider class the entry names")
          .isNotNull();
    }
  }

  @Test
  void theSuitesOfProtocol23ResolveFromTheFatJarAlone() throws Exception {
    URL jarUrl = fatJar().toUri().toURL();
    try (URLClassLoader loader =
        new URLClassLoader(new URL[] {jarUrl}, ClassLoader.getPlatformClassLoader())) {
      Class<?> accessor = Class.forName(ACCESSOR, true, loader);
      assertThat(accessor.getClassLoader())
          .as("Protocol23Suites comes from the jar, not from the test class path")
          .isSameAs(loader);

      for (String layer : new String[] {"link", "onion", "e2e", "signature"}) {
        Object suite = accessor.getMethod(layer).invoke(null);
        assertThat(suite).as(layer).isNotNull();
        assertThat(suite.getClass().getClassLoader()).as(layer).isSameAs(loader);
      }

      Object link = accessor.getMethod("link").invoke(null);
      for (String port : new String[] {"keyAgreement", "aead", "kdf"}) {
        Object implementation = link.getClass().getMethod(port).invoke(link);
        assertThat(implementation.getClass().getName())
            .as("the %s of the link suite is an adapter of the jar", port)
            .startsWith("im.redpanda.crypto.provider.bc.");
        assertThat(implementation.getClass().getClassLoader()).isSameAs(loader);
      }
      Object signature = accessor.getMethod("signature").invoke(null);
      Method signer = signature.getClass().getMethod("signer");
      assertThat(signer.invoke(signature).getClass().getName())
          .startsWith("im.redpanda.crypto.provider.bc.");
    }
  }
}
