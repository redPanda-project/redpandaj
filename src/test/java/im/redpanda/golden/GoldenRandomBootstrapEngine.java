package im.redpanda.golden;

import org.junit.platform.engine.EngineDiscoveryRequest;
import org.junit.platform.engine.ExecutionRequest;
import org.junit.platform.engine.TestDescriptor;
import org.junit.platform.engine.TestEngine;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.engine.UniqueId;
import org.junit.platform.engine.support.descriptor.EngineDescriptor;

/**
 * A JUnit Platform test engine without tests. Its only job is to exist: the launcher instantiates
 * every registered {@link TestEngine} (via {@code META-INF/services}) when it is created — before
 * discovery, hence before any test class and any production class is initialised — and that is the
 * moment {@link GoldenRandom#install(String)} has to run, so that the {@code static final
 * SecureRandom} fields of production classes are already created through {@link
 * GoldenRandomProvider}. This matters with Surefire's reused forks: a golden test may be the
 * hundredth class of its JVM.
 *
 * <p>A {@code LauncherSessionListener} would be the canonical hook, but {@code
 * junit-platform-launcher} is not on this project's test compile classpath (Surefire adds it only
 * at run time) and the golden branch must not touch the pom. {@code junit-platform-engine} is
 * (transitively through {@code junit-jupiter}).
 */
public final class GoldenRandomBootstrapEngine implements TestEngine {

  static final String ID = "redpanda-golden-random-bootstrap";

  static {
    GoldenRandom.install(GoldenRandom.BOOTSTRAP);
  }

  @Override
  public String getId() {
    return ID;
  }

  @Override
  public TestDescriptor discover(EngineDiscoveryRequest discoveryRequest, UniqueId uniqueId) {
    return new EngineDescriptor(uniqueId, "GoldenRandom bootstrap (no tests)");
  }

  @Override
  public void execute(ExecutionRequest request) {
    TestDescriptor root = request.getRootTestDescriptor();
    request.getEngineExecutionListener().executionStarted(root);
    request.getEngineExecutionListener().executionFinished(root, TestExecutionResult.successful());
  }
}
