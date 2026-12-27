package im.redpanda.transport;

import com.sun.net.httpserver.HttpServer;
import im.redpanda.crypto.Aead;
import java.beans.EventHandler;
import java.beans.Expression;
import java.beans.Statement;
import java.lang.instrument.Instrumentation;
import java.lang.management.ManagementFactory;
import java.rmi.Naming;
import java.util.prefs.Preferences;
import javax.naming.InitialContext;
import javax.script.ScriptEngineManager;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, J7r-1): a
 * {@code transport} class that reaches {@code javax.crypto} and builds a port without naming {@code
 * java.lang.reflect} — through {@code java.beans}, which calls methods by name, and the other JDK
 * areas that call, load or implement code by name (scripting, instrumentation, JMX, RMI, JNDI,
 * {@code jdk..}, {@code sun..}, {@code com.sun..}) — plus the reflective members of {@code Class}.
 * Test source only, so it never reaches the production class set the real rules check.
 */
public final class TransportCodeByNameFixture {

  public TransportCodeByNameFixture() {}

  /** AES-GCM by name: {@code Class.forName} and {@code Cipher.getInstance} through java.beans. */
  public static Object beansCipher() throws Exception {
    Object cipherClass =
        new Expression(Class.class, "forName", new Object[] {"javax.crypto.Cipher"}).getValue();
    Object cipher =
        new Expression(cipherClass, "getInstance", new Object[] {"AES/GCM/NoPadding"}).getValue();
    new Statement(cipher, "toString", new Object[0]).execute();
    return cipher;
  }

  /** An {@code Aead} without a class file. */
  public static Aead beansAead(Object target) {
    return EventHandler.create(Aead.class, target, "toString");
  }

  public static Object script() throws Exception {
    return new ScriptEngineManager().getEngineByName("js");
  }

  public static Class<?>[] instrumentation(Instrumentation instrumentation) {
    return instrumentation.getAllLoadedClasses();
  }

  public static Object jmx() {
    return ManagementFactory.getPlatformMBeanServer().getMBeanCount();
  }

  public static Object rmi() throws Exception {
    return Naming.lookup("rmi://localhost/cipher");
  }

  public static Object jndi() throws Exception {
    return new InitialContext().lookup("cipher");
  }

  public static Object jdkInternal() {
    return jdk.net.ExtendedSocketOptions.TCP_KEEPIDLE;
  }

  public static Object vendor() {
    return com.sun.management.OperatingSystemMXBean.class;
  }

  /** java.util.prefs is no package of the contexts either (it persists bytes outside the node). */
  public static void prefs(byte[] key) {
    Preferences.userRoot().putByteArray("k", key);
  }

  public static Object methodByName() throws Exception {
    return TransportCodeByNameFixture.class.getMethod("vendor").getName();
  }

  public static Object constructorByName() throws Exception {
    return TransportCodeByNameFixture.class.getDeclaredConstructor().getParameterCount();
  }

  @SuppressWarnings("deprecation")
  public static Object newInstance() throws Exception {
    return TransportCodeByNameFixture.class.newInstance();
  }

  /** Allowed: the updater's HTTP server is in com.sun, but reflects nothing. */
  public static Class<?> allowedHttpServer() {
    return HttpServer.class;
  }
}
