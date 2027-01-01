package im.redpanda.architecture;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/** Limits on the repository itself; paths are relative to the project directory. */
class RepositoryGuardsTest {

  private static final Path LARGE_FILES = Path.of("src/test/resources/large-files.txt");
  private static final int LARGE = 1000;

  private static final Pattern LISTED = Pattern.compile("(\\S+)\\s+(\\d+)\\s+(\\S.*)");

  /** Code fences are cut out before inline code is looked at. */
  private static final Pattern FENCE = Pattern.compile("(?ms)^\\s*```.*?^\\s*```");

  private static final Pattern INLINE_CODE = Pattern.compile("`([^`\n]+)`");
  private static final Pattern LINK = Pattern.compile("\\]\\(([^)\\s]+)\\)|\\ssrc=\"([^\"]+)\"");

  /** Inline code that starts like this names a file of the repository. */
  private static final Pattern REPO_PATH =
      Pattern.compile("(src|docs|tool|helpful|milestones|\\.github)/[\\w./-]+");

  @Test
  void largeFilesGrowOnlyWithANewNumberInTheList() throws IOException {
    Map<String, Integer> limits = new HashMap<>();
    List<String> problems = new ArrayList<>();
    for (String line : Files.readAllLines(LARGE_FILES)) {
      if (line.isBlank() || line.startsWith("#")) {
        continue;
      }
      Matcher entry = LISTED.matcher(line);
      if (!entry.matches()) {
        problems.add("needs path, lines and a reason: " + line);
      } else if (!Files.exists(Path.of(entry.group(1)))) {
        problems.add("no such file, remove its line: " + entry.group(1));
      } else {
        limits.put(entry.group(1), Integer.parseInt(entry.group(2)));
      }
    }
    for (Path file : files(Path.of("src/main/java"), ".java")) {
      String name = file.toString().replace('\\', '/');
      int lines = Files.readAllLines(file).size();
      int limit = limits.getOrDefault(name, LARGE);
      if (lines > limit) {
        problems.add(name + " has " + lines + " lines, allowed " + limit);
      }
    }
    assertThat(problems)
        .as(
            "Put new code into a class of its own, or raise the number in %s and change the reason",
            LARGE_FILES)
        .isEmpty();
  }

  @Test
  void theGuidesNameExistingPaths() throws IOException {
    List<Path> guides = new ArrayList<>(List.of(Path.of("AGENTS.md"), Path.of("README.md")));
    guides.addAll(files(Path.of("docs"), ".md"));
    List<String> missing = new ArrayList<>();
    for (Path guide : guides) {
      String text = FENCE.matcher(Files.readString(guide)).replaceAll("");
      Matcher code = INLINE_CODE.matcher(text);
      while (code.find()) {
        for (String word : code.group(1).split(" ")) {
          if (REPO_PATH.matcher(word).matches() && !Files.exists(Path.of(word))) {
            missing.add(guide + ": " + word);
          }
        }
      }
      Matcher link = LINK.matcher(text);
      while (link.find()) {
        String target = link.group(1) != null ? link.group(1) : link.group(2);
        target = target.replaceFirst("#.*", "");
        if (!target.isEmpty()
            && !target.contains(":")
            && !Files.exists(guide.resolveSibling(target))) {
          missing.add(guide + ": " + target);
        }
      }
    }
    assertThat(missing).as("Name the file where it is now, or drop the mention").isEmpty();
  }

  private static List<Path> files(Path directory, String suffix) throws IOException {
    try (Stream<Path> files = Files.walk(directory)) {
      return files.filter(file -> file.toString().endsWith(suffix)).sorted().toList();
    }
  }
}
