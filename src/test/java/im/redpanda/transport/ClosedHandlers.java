package im.redpanda.transport;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/** Closes the connection handlers which a test has built. */
final class ClosedHandlers implements AfterEachCallback {

  private final List<ConnectionHandler> built = new ArrayList<>();

  <H extends ConnectionHandler> H add(H handler) {
    built.add(handler);
    return handler;
  }

  @Override
  public void afterEach(ExtensionContext context) {
    built.forEach(ConnectionHandler::close);
    built.clear();
  }
}
