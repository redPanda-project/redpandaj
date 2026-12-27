#!/usr/bin/env python3
"""Mutation tests (PIT, Maven profile "mutation") for recently changed production classes.

Survivors do not fail the run; any tool error does. Run from anywhere inside the repository:
    python3 tool/nightly_mutation.py --base <sha> [--budget-minutes N]
"""
import argparse
import os
import re
import shutil
import signal
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path

MAIN, TEST = "src/main/java/", "src/test/java/"
OUT = Path("target/nightly-mutation")
COLUMNS = ["KILLED", "SURVIVED", "NO_COVERAGE", "TIMED_OUT"]
MAX_LISTED = 100


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def select_base(base):
    """Returns (commit or tree to diff against, description of the rule that applied)."""
    if base and subprocess.call(["git", "merge-base", "--is-ancestor", base, "HEAD"]) == 0:
        return base, f"changes since base `{base}`"
    why = f"base `{base}` is not an ancestor of HEAD" if base else "no base given"
    old = git("rev-list", "-1", "--first-parent", "--before=24 hours ago", "HEAD")
    old = old or git("hash-object", "-t", "tree", os.devnull)  # whole history is younger
    return old, f"changes of the last 24 hours ({why}), diff against `{old[:12]}`"


def maven(args, log, deadline):
    """Exit code of mvn, or None if it was killed (whole process group) at the deadline."""
    with open(log, "w") as out:
        process = subprocess.Popen(["mvn", "-B", "-Pmutation", *args], stdout=out,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return process.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            return None
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()


def tests_for(name):
    """Test classes (with their nested classes) that name the class; integration tests excluded."""
    word = re.compile(rf"\b{re.escape(name)}\b")
    found = []
    for path in sorted(Path(TEST).rglob("*.java")):
        if path.stem.endswith("IT"):
            continue
        if path.stem == name + "Test" or word.search(path.read_text(encoding="utf-8")):
            fqcn = ".".join(path.relative_to(TEST).with_suffix("").parts)
            found += [fqcn, fqcn + "$*"]
    return found


def run_class(fqcn, deadline):
    """Returns (status text or None, list of mutation elements, is tool error)."""
    path = fqcn.replace(".", "/")
    if not Path("target/classes", path + ".class").exists():
        return "not mutable (no class file)", [], False
    tests = tests_for(fqcn.rsplit(".", 1)[-1])
    if not tests:
        return "no test names it", [], False
    reports = OUT / fqcn
    reports.mkdir()
    code = maven(["org.pitest:pitest-maven:mutationCoverage", f"-DtargetClasses={fqcn},{fqcn}$*",
                  f"-DtargetTests={','.join(tests)}", f"-DreportsDirectory={reports.resolve()}"],
                 reports / "maven.log", deadline)
    if code is None:
        return "cut off by the time budget", [], False
    log = (reports / "maven.log").read_text(errors="replace")
    if code != 0:
        print(log[-6000:])
        return f"TOOL ERROR: mvn exit {code}, see maven.log", [], True
    try:
        mutations = ET.parse(reports / "mutations.xml").getroot().findall("mutation")
    except (OSError, ET.ParseError) as error:
        # Without any mutation PIT succeeds and may write no report; it says so in the log.
        if isinstance(error, FileNotFoundError) and re.search(r"Generated 0 mutations|No mutations found", log):
            return "not mutable (no mutations generated)", [], False
        print(log[-6000:])
        return f"TOOL ERROR: report missing or unreadable ({type(error).__name__})", [], True
    return (None if mutations else "not mutable (no mutations generated)"), mutations, False


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", default="", help="last commit already tested")
    parser.add_argument("--budget-minutes", type=float, default=45)
    options = parser.parse_args()
    deadline = time.monotonic() + options.budget_minutes * 60
    os.chdir(git("rev-parse", "--show-toplevel"))
    base, rule = select_base(options.base)
    changed = git("diff", "--name-only", "--diff-filter=d", base, "HEAD", "--", MAIN).splitlines()
    classes = [f[len(MAIN):-len(".java")].replace("/", ".") for f in changed if f.endswith(".java")]
    shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir(parents=True)
    print(f"Rule: {rule}; {len(classes)} changed classes", flush=True)

    lines = ["## Mutation tests", "", f"Selection: {rule}.", ""]
    listed, errors, skipped = [], [], []
    compiled = True
    if not classes:
        lines.append("No production class changed, nothing to mutate.")
    else:
        code = maven(["test-compile"], OUT / "compile.log", deadline)
        if code != 0:
            compiled = False
            print((OUT / "compile.log").read_text(errors="replace")[-6000:])
            errors.append("compile")
            lines.append(f"**TOOL ERROR: test-compile failed** ({'time budget' if code is None else f'mvn exit {code}'}).")
    if classes and compiled:
        lines += ["| Class | Mutants | Killed | Survived | No coverage | Timed out | Other | Seconds |",
                  "|---|--:|--:|--:|--:|--:|--:|--:|"]
        for fqcn in classes:
            start = time.monotonic()
            if start >= deadline:
                status, mutations, error = "not reached (time budget)", [], False
            else:
                status, mutations, error = run_class(fqcn, deadline)
            seconds = round(time.monotonic() - start)
            print(f"{fqcn}: {status or f'{len(mutations)} mutants'} ({seconds} s)", flush=True)
            if error:
                errors.append(fqcn)
            if status and "time budget" in status:
                skipped.append(fqcn)
            if status:
                lines.append(f"| {fqcn}: {status} | | | | | | | {seconds} |")
                continue
            counts = [sum(m.get("status") == c for m in mutations) for c in COLUMNS]
            cells = [len(mutations), *counts, len(mutations) - sum(counts), seconds]
            lines.append(f"| {fqcn} | " + " | ".join(map(str, cells)) + " |")
            for m in mutations:
                if m.get("status") in ("SURVIVED", "NO_COVERAGE"):
                    source = m.findtext("mutatedClass").split("$")[0].rsplit(".", 1)[0]
                    listed.append(f"- {m.get('status')} `{MAIN}{source.replace('.', '/')}/"
                                  f"{m.findtext('sourceFile')}:{m.findtext('lineNumber')}` "
                                  f"{m.findtext('mutator').rsplit('.', 1)[-1]}: {m.findtext('description')}")
    if listed:
        lines += ["", "### Surviving and uncovered mutants", "", *listed[:MAX_LISTED]]
        if len(listed) > MAX_LISTED:
            lines.append(f"\n... and {len(listed) - MAX_LISTED} more, see the HTML reports.")
    if skipped:
        print(f"::warning::Not mutation tested within the time budget: {', '.join(skipped)}")
    if errors:
        print(f"::error::Mutation tool errors: {', '.join(errors)}")

    summary = "\n".join(lines) + "\n"
    (OUT / "summary.md").write_text(summary, encoding="utf-8")
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as step:
            step.write(summary)
    print(summary)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
