package im.redpanda;

import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.testutil.IsolatedNodeClasses;
import java.nio.file.Path;
import java.util.Arrays;

/**
 * Child-JVM entry point for {@code AppCryptoStartCheckTest}: runs the real {@link App#main} in a
 * copy of the node's classes whose class path lacks the classes named in the arguments, in the
 * working directory the test chose. Whatever {@code main} does, including {@code System.exit},
 * happens in this JVM.
 *
 * <p>Arguments: a directory for the service registration file, then the hidden class names.
 */
public final class AppMainInIsolation {

  private AppMainInIsolation() {}

  public static void main(String[] args) throws Throwable {
    IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, BcAlgorithmProvider.class, Path.of(args[0]))
            .hiding(Arrays.copyOfRange(args, 1, args.length));
    isolated.invokeStatic(
        App.class, "main", new Class<?>[] {String[].class}, (Object) new String[0]);
  }
}
