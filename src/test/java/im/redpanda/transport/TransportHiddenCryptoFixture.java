package im.redpanda.transport;

import com.google.common.hash.Hashing;
import com.google.gson.JsonObject;
import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Kdf;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code transport} class that
 * does crypto without naming a crypto library, {@code java.security} or an adapter — through a
 * library that is on the class path anyway (Guava via mapdb), the JDK's MD5 behind {@code
 * java.util.UUID}, reflection, and a port implementation of its own. Plus what compiles to {@code
 * java.lang.invoke} bootstraps without being reflection (lambda, string concatenation, record,
 * pattern switch), which must pass. Test source only, so it never reaches the production class set
 * the real rules check.
 */
public final class TransportHiddenCryptoFixture {

  private TransportHiddenCryptoFixture() {}

  /** An HMAC without any crypto type in sight: Guava is a transitive dependency of mapdb. */
  public static byte[] guavaHmac(byte[] key, byte[] data) {
    return Hashing.hmacSha256(key).hashBytes(data).asBytes();
  }

  /** MD5 behind a java.util name. */
  public static String md5Uuid(byte[] data) {
    return UUID.nameUUIDFromBytes(data).toString();
  }

  /** An {@code Aead} the real codecs would accept, with no class that implements it. */
  public static Aead aeadByProxy() {
    return (Aead)
        Proxy.newProxyInstance(
            Aead.class.getClassLoader(), new Class<?>[] {Aead.class}, (proxy, method, args) -> 0);
  }

  public static Object cipherByName() throws ReflectiveOperationException {
    return Class.forName("javax.crypto.Cipher")
        .getMethod("getInstance", String.class)
        .invoke(null, "AES/GCM/NoPadding");
  }

  public static Class<?> cipherByLoader() throws ClassNotFoundException {
    return TransportHiddenCryptoFixture.class.getClassLoader().loadClass("javax.crypto.Cipher");
  }

  public static Object cipherByHandle() throws Throwable {
    return MethodHandles.lookup()
        .findStatic(
            MethodHandles.class, "lookup", MethodType.methodType(MethodHandles.Lookup.class))
        .invoke();
  }

  /** Allowed: a listed library. */
  public static int allowedLibrary() {
    return new JsonObject().size();
  }

  /**
   * {@code java.lang.reflect.Type}: production does not name it any more (round 1 pass 2), so it is
   * closed like the rest of {@code java.lang.reflect}; a {@code Type} is a cast away from a {@code
   * Class}.
   */
  public static String typeToken(Type type) {
    return type.getTypeName();
  }

  /** SecureRandom output behind a java.util name. */
  public static String secureRandomByUuid() {
    return UUID.randomUUID().toString();
  }

  /**
   * SHA-1 in a sub-package of a listed library (io.sentry is listed by class, io.sentry.util not at
   * all).
   */
  public static String sentrySha1(String text) {
    return io.sentry.util.StringUtils.calculateStringHash(text, io.sentry.NoOpLogger.getInstance());
  }

  /** MD5 in log4j-core (org.apache.logging.log4j is listed, its core.util is not). */
  public static String log4jMd5(String text) {
    return org.apache.logging.log4j.core.util.NameUtil.md5(text);
  }

  /** Allowed: all of this is invokedynamic with a java.lang.invoke bootstrap, none of it named. */
  public static String allowedInvokedynamic(Object value, String suffix) {
    Supplier<String> lambda = () -> "value " + value + suffix;
    String pattern =
        switch (value) {
          case String text when text.isEmpty() -> "empty";
          case Integer number -> "number " + number;
          default -> lambda.get();
        };
    return pattern + new Pair(1, suffix) + new Pair(1, suffix).equals(value);
  }

  /** A record: toString, equals and hashCode bootstrap through ObjectMethods. */
  public record Pair(int number, String text) {}

  /** A port of its own. */
  public static final class OwnAead implements Aead {
    @Override
    public AlgId algId() {
      return null;
    }

    @Override
    public int keyLength() {
      return 32;
    }

    @Override
    public int nonceLength() {
      return 12;
    }

    @Override
    public int tagLength() {
      return 16;
    }

    @Override
    public byte[] seal(byte[] key, byte[] nonce, byte[] plaintext, byte[] aad) {
      return plaintext;
    }

    @Override
    public byte[] open(byte[] key, byte[] nonce, byte[] ciphertext, byte[] aad) {
      return ciphertext;
    }
  }

  /** A port extended into a functional interface, so that a lambda could implement it. */
  public interface OwnKdf extends Kdf {
    @Override
    default AlgId algId() {
      return null;
    }

    @Override
    default int hashLength() {
      return 32;
    }

    @Override
    default int maxExpandLength() {
      return 255 * 32;
    }

    @Override
    default byte[] extract(byte[] salt, byte[] ikm) {
      return hash(ikm);
    }

    @Override
    default byte[] expand(byte[] prk, byte[] info, int length) {
      return hash(prk);
    }
  }
}
