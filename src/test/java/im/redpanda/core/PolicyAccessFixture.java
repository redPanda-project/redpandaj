package im.redpanda.core;

import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.PolicyStore;
import im.redpanda.crypto.policy.PolicyStoreException;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.ops.Settings;
import java.security.InvalidKeyException;
import java.util.List;
import java.util.Optional;

/** Offends the rules about who uses the policy adapters and who hands a policy in. */
public final class PolicyAccessFixture {

  void overwrite(PolicyFile file) throws PolicyStoreException {
    file.save(new byte[0]);
  }

  Optional<TrustedRoot> read(SuiteRegistry registry) {
    return PolicyRootFile.embedded(registry);
  }

  Optional<TrustedRoot> choose() {
    return EmbeddedRoot.choose(Optional::empty, Optional::empty);
  }

  NodePolicy wrap(PolicyService service) {
    return new NodePolicy(service);
  }

  PolicyService serve(SuiteRegistry registry, TrustedRoot root, PolicyStore store) {
    return new PolicyService(registry, root, store);
  }

  TrustedRoot trust(RootProfile profile) {
    return new TrustedRoot(profile, 1, new byte[1]);
  }

  RootProfile profile(SuiteRegistry registry) throws InvalidKeyException {
    return RootProfile.of(registry, 1, List.of());
  }

  void accept(PolicyService service) {
    service.accept(new byte[0]);
  }

  String testRoot() {
    return Settings.TEST_ROOT;
  }

  void replace(ServerContext serverContext) {
    serverContext.setNodePolicy(null);
  }

  void startAgain(ServerContext serverContext) {
    PolicyStartup.start(serverContext);
  }

  void startWithAChoiceOfItsOwn(ServerContext serverContext) {
    PolicyStartup.start(serverContext, null, null, null, (embedded, injected) -> injected.get());
  }
}
