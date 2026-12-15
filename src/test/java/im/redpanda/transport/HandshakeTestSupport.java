package im.redpanda.transport;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.channels.SelectionKey;

/**
 * Test-only bridge for the golden tests of T189 ({@code
 * im.redpanda.golden.HandshakeWireGoldenTest}): hands one selector event of a handshaking
 * connection to {@code ConnectionHandler.handlePeerInHandshake(SelectionKey)}, as the selector
 * thread does, without starting that thread (its selector is a JVM-wide static).
 *
 * <p>The method is private and has no other way in, so this is the one place that reaches it by
 * reflection — exactly as {@code ConnectionHandlerCoalescedHandshakeTest}, {@code
 * ConnectionHandlerCoalescedPublicKeyTest} and {@code ConnectionHandlerMalformedPublicKeyTest} do.
 * Frozen with the golden tests: the name and the parameter list of that method must stay.
 */
public final class HandshakeTestSupport {

  private HandshakeTestSupport() {}

  /** Runs {@code handler.handlePeerInHandshake(key)}; rethrows what it throws. */
  public static void handleHandshakeEvent(ConnectionHandler handler, SelectionKey key)
      throws Exception {
    Method method =
        ConnectionHandler.class.getDeclaredMethod("handlePeerInHandshake", SelectionKey.class);
    method.setAccessible(true);
    try {
      method.invoke(handler, key);
    } catch (InvocationTargetException e) {
      if (e.getCause() instanceof Exception cause) {
        throw cause;
      }
      throw e;
    }
  }
}
