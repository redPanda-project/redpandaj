import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import com.tngtech.archunit.thirdparty.org.objectweb.asm.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.*;
import javax.tools.*;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.engine.UniqueId;
import org.junit.platform.launcher.*;
import org.junit.platform.launcher.core.*;

/** The two JVM steps behind {@code tool/t} (T252): "build" (incremental compile) and "run". */
public class FastTest {
  static final Path T = Path.of(".t"), TXN = T.resolve("txn"), GEN = T.resolve("gen");
  static final Path MAIN = T.resolve("target/classes"), TEST = T.resolve("target/test-classes");
  // ^ ArchUnit tells tests from product code by "/target/test-classes/" in the path
  static final String TESTS = "src/test/java";
  static final Map<String, String> state = new TreeMap<>(); // source -> content hash
  static final Set<String> stashed = new HashSet<>(); // sources whose old classes are in TXN
  static boolean rewired; // a type got other supertypes: compile all that follows

  static class Failed extends RuntimeException { // expected failure: message only
    Failed(String message) {
      super(message, null, false, false);
    }
  }

  public static void main(String[] args) throws Exception {
    if (args[0].equals("run")) {
      run();
      return;
    }
    try {
      build(Arrays.copyOfRange(args, 1, args.length));
    } catch (Failed e) {
      System.out.println(e.getMessage());
      System.exit(1);
    }
  }

  static void build(String[] args) throws Exception {
    boolean compileOnly = args[0].equals("--compile");
    List<String> selected = compileOnly ? null : select(args); // fails before compiling
    Path stateFile = T.resolve("state");
    // A leftover transaction means a killed run: nothing below .t can be trusted.
    if (compileOnly || Files.exists(TXN) || !Files.exists(stateFile)) {
      for (Path p : List.of(MAIN, TEST, GEN, TXN, stateFile)) delete(p);
    }
    if (Files.exists(stateFile)) {
      for (String line : Files.readAllLines(stateFile)) state.put(line.substring(65), line.substring(0, 64));
    }
    Files.createDirectories(TXN);
    Map<String, String> next = new TreeMap<>();
    try {
      protos();
      resources(Path.of("src/main/resources"), MAIN);
      resources(Path.of("src/test/resources"), TEST);
      Set<String> affected = phase(next, List.of("src/main/java", GEN.toString()), MAIN, Set.of());
      phase(next, List.of(TESTS), TEST, affected);
    } catch (Throwable e) {
      for (String source : stashed) for (Path c : classesOf(source)) Files.delete(c);
      for (Path old : files(TXN, "")) move(old, T.resolve(TXN.relativize(old)));
      delete(TXN);
      throw e;
    }
    Path tmp = T.resolve("state.new");
    Files.write(tmp, next.entrySet().stream().map(e -> e.getValue() + " " + e.getKey()).toList());
    Files.move(tmp, stateFile, StandardCopyOption.ATOMIC_MOVE);
    delete(TXN);
    if (compileOnly) System.out.println("OK compiled " + next.size() + " sources, " + seconds());
    else Files.write(T.resolve("selected"), selected);
  }

  /** Lines "class TAB method TAB argument"; the argument is empty where zero tests are fine. */
  static List<String> select(String[] args) throws Exception {
    Map<String, Path> tests = new TreeMap<>();
    for (Path p : files(Path.of(TESTS), ".java")) {
      String rel = Path.of(TESTS).relativize(p).toString();
      tests.put(rel.substring(0, rel.length() - 5).replace('/', '.'), p);
    }
    if (!args[0].equals("--changed")) {
      List<String> result = new ArrayList<>();
      for (String arg : args) {
        String[] part = arg.split("#", 2);
        String outer = part[0].split("\\$")[0];
        List<String> found = tests.keySet().stream().filter(n -> n.equals(outer) || n.endsWith("." + outer)).toList();
        if (found.isEmpty()) throw new Failed("FAILED unknown test class: " + part[0]);
        for (String name : found) {
          result.add(name + part[0].substring(outer.length()) + "\t" + (part.length > 1 ? part[1] : "") + "\t" + arg);
        }
      }
      return result;
    }
    String base = git("merge-base", args.length > 1 ? args[1] : "origin/main", "HEAD").get(0);
    List<String> changed = new ArrayList<>(git("diff", "--name-only", "--no-renames", base));
    changed.addAll(git("ls-files", "--others", "--exclude-standard"));
    Set<String> words = new HashSet<>(), prefixes = new HashSet<>(), fileNames = new HashSet<>();
    for (String path : changed) {
      String file = Path.of(path).getFileName().toString();
      if (path.matches("src/(main|test)/java/.*\\.java")) {
        words.add(file.substring(0, file.length() - 5));
        if (path.startsWith("src/main")) prefixes.add(file.substring(0, file.length() - 5));
      } else if (path.endsWith(".proto")) {
        String text = Files.exists(Path.of(path)) ? Files.readString(Path.of(path)) : String.join("\n", git("show", base + ":" + path));
        PROTO_NAMES.matcher(text).results().forEach(m -> words.add(m.group(1) != null ? m.group(1) : m.group(2)));
      } else if (path.equals("pom.xml")) {
        System.out.println("note: pom.xml changed; this selection does not cover it, Maven/CI does");
      } else if (path.matches("src/(main|test)/resources/.*")) {
        fileNames.add(file);
      }
    }
    Pattern mention = words(words);
    List<String> result = new ArrayList<>();
    for (var test : tests.entrySet()) {
      String name = test.getKey(), simple = name.substring(name.lastIndexOf('.') + 1);
      if (!simple.matches("Test.*|.*(Test|Tests|TestCase)")) continue; // Surefire's patterns, no *IT
      String text = Files.readString(test.getValue());
      if (name.matches(".*\\.(arch|architecture)\\..*")
          || words.contains(simple)
          || prefixes.stream().anyMatch(x -> simple.startsWith(x) && simple.endsWith("Test"))
          || mention != null && mention.matcher(text).find()
          || fileNames.stream().anyMatch(text::contains)) {
        result.add(name + "\t\t");
      }
    }
    System.out.println("--changed: " + result.size() + " test classes selected");
    return result;
  }

  static final Pattern PROTO_NAMES =
      Pattern.compile("(?m)^(?:message|enum)\\s+(\\w+)|^option\\s+java_outer_classname\\s*=\\s*\"(\\w+)\"");

  static List<String> git(String... args) throws Exception {
    List<String> command = new ArrayList<>(List.of("git"));
    command.addAll(List.of(args));
    Process p = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start();
    List<String> out = p.inputReader().lines().toList();
    if (p.waitFor() != 0) throw new Failed("FAILED git " + String.join(" ", args));
    return out;
  }

  static void protos() throws Exception {
    List<Path> protos = files(Path.of("src/main/proto"), ".proto");
    StringBuilder all = new StringBuilder();
    for (Path p : protos) all.append(p).append(hash(p));
    Path marker = GEN.resolve(".hash");
    if (Files.exists(marker) && Files.readString(marker).equals(all.toString())) return;
    String jar = Stream.of(System.getProperty("java.class.path").split(":"))
        .filter(e -> e.contains("/protobuf-java/")).findFirst().orElseThrow();
    String repo = jar.substring(0, jar.indexOf("/com/google/protobuf/"));
    String version = Path.of(jar).getParent().getFileName().toString();
    String os = System.getProperty("os.arch").equals("aarch64") ? "linux-aarch_64" : "linux-x86_64";
    Path protoc = Path.of(repo, "com/google/protobuf/protoc", version, "protoc-" + version + "-" + os + ".exe");
    if (!Files.exists(protoc)) {
      exec("mvn", "-q", "dependency:get", "-Dartifact=com.google.protobuf:protoc:" + version + ":exe:" + os);
    }
    Path copy = Files.copy(protoc, T.resolve("protoc"), StandardCopyOption.REPLACE_EXISTING);
    copy.toFile().setExecutable(true);
    delete(GEN);
    Files.createDirectories(GEN);
    List<String> command = new ArrayList<>(List.of(copy.toString(), "-Isrc/main/proto", "--java_out=" + GEN));
    protos.forEach(p -> command.add(p.toString()));
    exec(command.toArray(String[]::new));
    Files.writeString(marker, all);
  }

  static void exec(String... command) throws Exception {
    Process p = new ProcessBuilder(command).redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes());
    if (p.waitFor() != 0) throw new Failed(out + "FAILED " + command[0]);
  }

  static void resources(Path from, Path to) throws Exception {
    for (Path p : files(to, "")) {
      if (!p.toString().endsWith(".class") && !Files.exists(from.resolve(to.relativize(p)))) Files.delete(p);
    }
    for (Path p : files(from, "")) {
      Path target = to.resolve(from.relativize(p));
      if (Files.exists(target) && Files.mismatch(p, target) < 0) continue;
      Files.createDirectories(target.getParent());
      Files.copy(p, target, StandardCopyOption.REPLACE_EXISTING);
    }
  }

  /**
   * Compiles the changed sources below {@code roots}, then everything that depends on a class whose
   * ABI changed, until nothing new turns up. Returns those classes for the next phase.
   */
  static Set<String> phase(Map<String, String> next, List<String> roots, Path out, Set<String> carried)
      throws Exception {
    Map<String, String> sources = new TreeMap<>();
    for (String root : roots) for (Path p : files(Path.of(root), ".java")) sources.put(p.toString(), hash(p));
    next.putAll(sources);
    Set<String> todo = new TreeSet<>(sources.keySet());
    todo.removeIf(s -> sources.get(s).equals(state.get(s)));
    Map<String, byte[]> before = new HashMap<>();
    for (String s : state.keySet()) {
      if (roots.stream().anyMatch(r -> s.startsWith(r + "/")) && !sources.containsKey(s)) stash(s, before);
    }
    if (rewired) todo.addAll(sources.keySet());
    Set<String> affected = new HashSet<>(carried);
    if (todo.isEmpty() && before.isEmpty() && carried.isEmpty()) return affected;
    while (true) {
      if (todo.size() * 3 > sources.size()) todo.addAll(sources.keySet());
      for (String s : todo) {
        if (!stashed.contains(s)) stash(s, before);
        else for (Path c : classesOf(s)) Files.delete(c);
      }
      if (!todo.isEmpty()) compile(todo, out);
      Map<String, byte[]> after = new HashMap<>();
      for (String s : todo) for (Path c : classesOf(s)) abi(Files.readAllBytes(c), after);
      affected = new HashSet<>(carried);
      for (var names : List.of(before.keySet(), after.keySet())) {
        for (String n : names) if (!Arrays.equals(before.get(n), after.get(n))) affected.add(n);
      }
      if (affected.isEmpty()) return affected;
      // Callers can depend on a supertype they never name (throws clauses, type arguments).
      rewired |= before.keySet().stream()
          .anyMatch(n -> after.containsKey(n) && !supertypes(before.get(n)).equals(supertypes(after.get(n))));
      if (rewired && todo.addAll(sources.keySet())) continue;
      Set<String> dependents = dependents(affected, sources.keySet(), roots, out);
      if (todo.containsAll(dependents)) return affected;
      todo.addAll(dependents);
    }
  }

  /** Extends {@code affected} by all subtypes and returns the sources that may refer to one. */
  static Set<String> dependents(Set<String> affected, Set<String> sources, List<String> roots, Path out)
      throws IOException {
    Map<Path, ClassReader> classes = new HashMap<>();
    for (Path p : files(out, ".class")) classes.put(p, new ClassReader(Files.readAllBytes(p)));
    for (boolean grown = true; grown; ) {
      grown = false;
      for (ClassReader c : classes.values()) {
        if (Stream.concat(Stream.of(c.getSuperName()), Stream.of(c.getInterfaces())).anyMatch(s -> s != null && affected.contains(s))) {
          grown |= affected.add(c.getClassName());
        }
      }
    }
    Set<String> result = new HashSet<>();
    for (var e : classes.entrySet()) {
      if (affected.stream().noneMatch(a -> names(e.getValue(), a))) continue;
      Path pkg = out.relativize(e.getKey().getParent());
      for (String root : roots) {
        String source = Path.of(root).resolve(pkg).resolve(sourceFile(e.getValue())).toString();
        if (sources.contains(source)) result.add(source);
      }
    }
    // Inlined constants leave no trace in the class file, and a new class can shadow another one.
    Pattern mention = words(affected.stream().map(a -> a.substring(Math.max(a.lastIndexOf('/'), a.lastIndexOf('$')) + 1)).collect(Collectors.toSet()));
    for (String s : sources) {
      if (mention.matcher(Files.readString(Path.of(s))).find()) result.add(s);
    }
    return result;
  }

  static boolean names(ClassReader c, String name) {
    for (int i = 1; i < c.getItemCount(); i++) {
      int at = c.getItem(i);
      if (at > 0 && c.readByte(at - 1) == 1) {
        byte[] bytes = new byte[c.readUnsignedShort(at)];
        for (int k = 0; k < bytes.length; k++) bytes[k] = (byte) c.readByte(at + 2 + k);
        if (new String(bytes, StandardCharsets.UTF_8).contains(name)) return true;
      }
    }
    return false;
  }

  static Pattern words(Set<String> words) {
    if (words.isEmpty()) return null;
    return Pattern.compile("\\b(" + words.stream().map(Pattern::quote).collect(Collectors.joining("|")) + ")\\b");
  }

  /** Puts what other sources can see of a class into {@code into}; anonymous and local ones cannot be seen. */
  static void abi(byte[] bytes, Map<String, byte[]> into) {
    ClassReader reader = new ClassReader(bytes);
    String name = reader.getClassName();
    if (name.matches(".*\\$\\d.*")) return;
    ClassWriter writer = new ClassWriter(0);
    int hidden = Opcodes.ACC_PRIVATE | Opcodes.ACC_SYNTHETIC;
    reader.accept(new ClassVisitor(Opcodes.ASM9, writer) {
      @Override
      public FieldVisitor visitField(int access, String n, String d, String s, Object value) {
        return (access & hidden) != 0 ? null : super.visitField(access, n, d, s, value);
      }

      @Override
      public MethodVisitor visitMethod(int access, String n, String d, String s, String[] thrown) {
        return (access & hidden) != 0 || n.equals("<clinit>") ? null : super.visitMethod(access, n, d, s, thrown);
      }

      @Override
      public void visitInnerClass(String inner, String outer, String n, int access) {
        if (name.equals(outer) && (access & hidden) == 0) super.visitInnerClass(inner, outer, n, access);
      }

      @Override
      public void visitNestHost(String host) {}

      @Override
      public void visitNestMember(String member) {}

      @Override
      public void visitOuterClass(String owner, String n, String d) {}
    }, ClassReader.SKIP_CODE | ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
    into.put(name, writer.toByteArray());
  }

  /** Superclass, interfaces, their type arguments and permitted subclasses. */
  static List<String> supertypes(byte[] bytes) {
    List<String> result = new ArrayList<>();
    new ClassReader(bytes).accept(new ClassVisitor(Opcodes.ASM9) {
      @Override
      public void visit(int version, int access, String n, String signature, String parent, String[] interfaces) {
        result.add(signature + " " + parent + " " + Arrays.toString(interfaces));
      }

      @Override
      public void visitPermittedSubclass(String subclass) {
        result.add(subclass);
      }
    }, ClassReader.SKIP_CODE);
    return result;
  }

  static String sourceFile(ClassReader c) {
    String[] file = {""};
    c.accept(new ClassVisitor(Opcodes.ASM9) {
      @Override
      public void visitSource(String source, String debug) {
        file[0] = source;
      }
    }, ClassReader.SKIP_CODE);
    return file[0];
  }

  static List<Path> classesOf(String source) throws IOException {
    Path path = Path.of(source);
    Path root = Stream.of(Path.of("src/main/java"), GEN, Path.of(TESTS)).filter(path::startsWith).findFirst().orElseThrow();
    Path dir = (root.endsWith(TESTS) ? TEST : MAIN).resolve(root.relativize(path)).getParent();
    List<Path> result = new ArrayList<>();
    if (!Files.isDirectory(dir)) return result;
    try (var entries = Files.newDirectoryStream(dir, "*.class")) {
      for (Path c : entries) {
        if (sourceFile(new ClassReader(Files.readAllBytes(c))).equals(path.getFileName().toString())) result.add(c);
      }
    }
    return result;
  }

  static void stash(String source, Map<String, byte[]> before) throws IOException {
    for (Path c : classesOf(source)) {
      abi(Files.readAllBytes(c), before);
      move(c, TXN.resolve(T.relativize(c)));
    }
    stashed.add(source);
  }

  static void compile(Set<String> sources, Path out) throws IOException {
    JavaCompiler javac = ToolProvider.getSystemJavaCompiler();
    String deps = System.getProperty("java.class.path"); // .t/tool first, harmless
    String lombok = Stream.of(deps.split(":")).filter(e -> e.contains("/lombok/")).findFirst().orElseThrow();
    Files.createDirectories(out);
    Files.createDirectories(T.resolve("empty"));
    var diagnostics = new DiagnosticCollector<JavaFileObject>();
    var log = new StringWriter();
    try (var files = javac.getStandardFileManager(diagnostics, Locale.ROOT, StandardCharsets.UTF_8)) {
      List<String> options = List.of("--release", "21", "-encoding", "UTF-8", "-g", "-implicit:none",
          "-sourcepath", T.resolve("empty").toString(), "-processorpath", lombok, "-d", out.toString(),
          "-classpath", out + ":" + (out.equals(TEST) ? MAIN + ":" : "") + deps);
      boolean ok = javac.getTask(log, files, diagnostics, options, null, files.getJavaFileObjectsFromStrings(sources)).call();
      for (var d : diagnostics.getDiagnostics()) log.write(d.toString() + "\n");
      Files.writeString(T.resolve("test.log"), log.toString(), StandardOpenOption.APPEND);
      if (ok) return;
      var errors = diagnostics.getDiagnostics().stream().filter(d -> d.getKind() == Diagnostic.Kind.ERROR).toList();
      errors.stream().limit(20).forEach(d -> System.out.println(
          (d.getSource() == null ? "javac" : d.getSource().getName()) + ":" + d.getLineNumber()
              + ": error: " + d.getMessage(Locale.ROOT).replaceAll("\\s+", " ")));
      throw new Failed("COMPILE FAILED " + out.getFileName() + ": " + errors.size() + " errors (log .t/test.log)");
    }
  }

  record Selector(String type, String method, String argument) {
    boolean matches(UniqueId id) {
      String full = className(id);
      return (full.equals(type) || full.startsWith(type + "$")) && (method.isEmpty() || member(id).equals(method));
    }
  }

  static String className(UniqueId id) {
    StringBuilder name = new StringBuilder();
    for (var s : id.getSegments()) {
      if (s.getType().equals("class")) name.replace(0, name.length(), s.getValue());
      if (s.getType().equals("nested-class")) name.append('$').append(s.getValue());
    }
    return name.toString();
  }

  static String member(UniqueId id) {
    for (var s : id.getSegments()) {
      if (s.getType().matches("method|test-template|test-factory|field")) return s.getValue().split("\\(")[0];
    }
    return "";
  }

  static void run() throws Exception {
    List<Selector> selectors = Files.readAllLines(T.resolve("selected")).stream()
        .map(l -> l.split("\t", -1)).map(p -> new Selector(p[0], p[1], p[2])).toList();
    PostDiscoveryFilter filter = d -> org.junit.platform.engine.FilterResult.includedIf(
        selectors.stream().anyMatch(s -> s.matches(d.getUniqueId())));
    var request = LauncherDiscoveryRequestBuilder.request()
        .selectors(selectors.stream().map(s -> selectClass(s.type())).toList()).filters(filter).build();
    Report report = new Report(selectors);
    LauncherFactory.create().execute(request, report);
    boolean missing = false;
    for (Selector s : selectors) {
      if (s.argument().isEmpty() || report.hit.contains(s.argument())) continue;
      report.line("FAIL no tests found for " + s.argument());
      missing = true;
    }
    boolean ok = report.failed == 0 && report.tests > 0 && !missing;
    report.line((ok ? "OK " : "FAILED ") + report.tests + " tests, " + report.failed + " failed, "
        + report.skipped + " skipped, " + seconds() + " (log .t/test.log)");
    Thread.ofPlatform().daemon().start(() -> { // a hanging shutdown hook must not hang the run
      try {
        Thread.sleep(10_000);
        Runtime.getRuntime().halt(ok ? 0 : 1);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    System.exit(ok ? 0 : 1);
  }

  static class Report implements TestExecutionListener {
    final List<Selector> selectors;
    final Set<String> hit = new HashSet<>();
    TestPlan plan;
    int tests, failed, skipped;

    Report(List<Selector> selectors) {
      this.selectors = selectors;
    }

    @Override
    public void testPlanExecutionStarted(TestPlan testPlan) {
      plan = testPlan;
    }

    @Override
    public synchronized void executionSkipped(TestIdentifier id, String reason) {
      skip(id);
    }

    /** A skipped container counts as each of the tests (childless nodes) below it. */
    void skip(TestIdentifier id) {
      var below = plan.getDescendants(id).stream().filter(d -> plan.getChildren(d).isEmpty()).toList();
      for (TestIdentifier leaf : below.isEmpty() ? List.of(id) : below) {
        count(leaf);
        skipped++;
      }
    }

    void count(TestIdentifier id) {
      tests++;
      for (Selector s : selectors) if (s.matches(id.getUniqueIdObject())) hit.add(s.argument());
    }

    @Override
    public synchronized void executionFinished(TestIdentifier id, TestExecutionResult result) {
      var status = result.getStatus();
      if (!id.isTest() && status != TestExecutionResult.Status.FAILED) return;
      count(id);
      if (status == TestExecutionResult.Status.ABORTED) skipped++;
      if (status != TestExecutionResult.Status.FAILED) return;
      failed++;
      Throwable thrown = result.getThrowable().orElseThrow();
      thrown.printStackTrace();
      UniqueId unique = id.getUniqueIdObject();
      String type = className(unique), top = type.split("\\$")[0];
      String where = frame(thrown, top);
      if (where == null) where = frame(thrown, "im.redpanda.");
      String name = type.substring(type.lastIndexOf('.') + 1) + (member(unique).isEmpty() ? "" : "." + member(unique));
      if (unique.toString().matches(".*\\[(test-template-invocation|dynamic-).*")) name += "[" + id.getDisplayName() + "]";
      String why = (thrown.getClass().getSimpleName() + ": " + thrown.getMessage()).replaceAll("\\s+", " ");
      line("FAIL " + name + "(" + (where == null ? "?" : where) + ") " + why.substring(0, Math.min(200, why.length())));
    }

    static String frame(Throwable thrown, String prefix) {
      for (Throwable t = thrown; t != null; t = t.getCause()) {
        for (StackTraceElement e : t.getStackTrace()) {
          String c = e.getClassName();
          if (prefix.endsWith(".") ? c.startsWith(prefix) : c.equals(prefix) || c.startsWith(prefix + "$")) {
            return e.getFileName() + ":" + e.getLineNumber();
          }
        }
      }
      return null;
    }

    void line(String text) {
      try {
        Files.writeString(T.resolve("result"), text + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  static String seconds() {
    return String.format(Locale.ROOT, "%.1fs", (System.currentTimeMillis() - Long.parseLong(System.getenv("T_START"))) / 1000.0);
  }

  static List<Path> files(Path dir, String suffix) throws IOException {
    if (!Files.isDirectory(dir)) return List.of();
    try (var walk = Files.walk(dir)) {
      return walk.filter(p -> Files.isRegularFile(p) && p.toString().endsWith(suffix)).sorted().toList();
    }
  }

  static String hash(Path file) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)));
  }

  static void move(Path from, Path to) throws IOException {
    Files.createDirectories(to.getParent());
    Files.move(from, to, StandardCopyOption.REPLACE_EXISTING);
  }

  static void delete(Path path) throws IOException {
    if (!Files.exists(path)) return;
    try (var walk = Files.walk(path)) {
      for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) Files.delete(p);
    }
  }
}
