package im.redpanda.core;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;

/** Root files of the test roots (TEST KEYS ONLY) and a capture of the policy log lines. */
final class PolicyTestSupport {

  private PolicyTestSupport() {}

  static JsonObject rootJson(TestRoots.TestRoot root, long floor, byte[] baseline) {
    JsonObject json = StateFormat.document(PolicyRootFile.FORMAT, PolicyRootFile.VERSION);
    json.addProperty("rootProfile", root.profileId());
    json.addProperty("minPolicyEpoch", floor);
    JsonArray keys = new JsonArray();
    root.encodedPublicKeys().forEach(key -> keys.add(Base64.getEncoder().encodeToString(key)));
    json.add("publicKeys", keys);
    json.addProperty("signedBaseline", Base64.getEncoder().encodeToString(baseline));
    return json;
  }

  static File write(File file, JsonObject json) throws IOException {
    Files.writeString(file.toPath(), new Gson().toJson(json));
    return file;
  }

  static File rootFile(File file, TestPolicies policies, long baselineEpoch) throws IOException {
    return write(file, rootJson(policies.root, 1, policies.signed(baselineEpoch)));
  }

  /** The log lines of the given classes from this thread while the capture is open. */
  static final class LogCapture extends AbstractAppender implements AutoCloseable {
    record Line(Level level, String message) {}

    final List<Line> lines = new CopyOnWriteArrayList<>();
    private final long thread = Thread.currentThread().threadId();
    private final LoggerContext context = (LoggerContext) LogManager.getContext(false);
    private final List<String> loggers = new ArrayList<>();

    LogCapture(Class<?>... classes) {
      super("PolicyTestAppender", null, null, true, Property.EMPTY_ARRAY);
      start();
      for (Class<?> type : classes) {
        LoggerConfig config = new LoggerConfig(type.getName(), Level.ALL, false);
        config.addAppender(this, Level.ALL, null);
        context.getConfiguration().addLogger(type.getName(), config);
        loggers.add(type.getName());
      }
      context.updateLoggers();
    }

    List<String> at(Level level) {
      return lines.stream().filter(l -> l.level() == level).map(Line::message).toList();
    }

    @Override
    public void append(LogEvent event) {
      if (event.getThreadId() == thread) {
        lines.add(new Line(event.getLevel(), event.getMessage().getFormattedMessage()));
      }
    }

    @Override
    public void close() {
      loggers.forEach(context.getConfiguration()::removeLogger);
      context.updateLoggers();
      stop();
    }
  }
}
