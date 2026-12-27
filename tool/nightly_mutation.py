#!/usr/bin/env python3
"""Mutation tests (PIT, Maven profile "mutation") for recently changed production classes.

Survivors do not fail the run; any tool error does (exit 1, or 2 for a bad --base). Classes that
the time budget leaves out go to target/nightly-mutation/pending.txt, for --pending of the next run.
    python3 tool/nightly_mutation.py [--base <sha>] [--pending <file>] [--budget-minutes N]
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
BROKEN = ["NOT_STARTED", "STARTED"]  # PIT did not get a result: a tool error
CRASHED = ["RUN_ERROR", "MEMORY_ERROR"]  # a mutant may kill its JVM; an error if all executed do
MAX_LISTED = 100
MAX_TESTS = 40  # more naming test classes than this: only the near ones
CLASS_SECONDS = 600
SCHEDULED = os.environ.get("GITHUB_EVENT_NAME") == "schedule"  # only its pending.txt is read
NOT_REACHED = "not finished (time budget), " + ("carried over" if SCHEDULED else "not reached")
CLASS_LIMIT = "cut off by the class limit"


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def commit_of(name):
    """Full hash of the commit that name stands for, or "" if there is none."""
    found = subprocess.run(["git", "rev-parse", "--verify", "--quiet", "--end-of-options",
                            name + "^{commit}"], capture_output=True, text=True)
    return found.stdout.strip()


def is_ancestor(commit):
    return subprocess.call(["git", "merge-base", "--is-ancestor", commit, "HEAD"]) == 0


def select_base(by_hand, last_green):
    """Returns (commit or tree to diff against, description of the rule that applied).

    A base given by hand is strict (ValueError), the automatic one falls back.
    """
    if by_hand:
        commit = commit_of(by_hand)
        if not commit or not is_ancestor(commit):
            raise ValueError(f"--base {by_hand!r} is not a commit that is an ancestor of HEAD")
        return commit, f"changes since base `{by_hand}`"
    why = "no earlier scheduled run or base"
    if last_green:
        commit = commit_of(last_green)
        if commit and is_ancestor(commit):
            return commit, f"changes since the last green run `{commit[:12]}`"
        common = subprocess.run(["git", "merge-base", commit, "HEAD"], capture_output=True,
                                text=True).stdout.strip() if commit else ""
        if common:
            return common, (f"changes since `{common[:12]}`, the merge base with the last green "
                            f"run `{commit[:12]}`")
        why = f"no merge base with the last green run `{last_green[:12]}`"
        print(f"::warning::{why}; using the changes of the last 24 hours.")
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


def select_tests(fqcn):
    """Returns (test classes to run, "used/naming" text). Integration tests are excluded."""
    package, name = fqcn.rsplit(".", 1)
    word = re.compile(rf"\b{re.escape(name)}\b")
    tests, naming = {}, []
    for path in sorted(Path(TEST).rglob("*.java")):
        text = path.read_text(encoding="utf-8")
        # helpers do not count: a test is called *Test(s) or has a @...Test annotation
        if path.stem.endswith("IT") or not (path.stem.endswith(("Test", "Tests"))
                                            or re.search(r"@\w*Test(Factory|Template)?\b", text)):
            continue
        test = ".".join(path.relative_to(TEST).with_suffix("").parts)
        tests[test] = path.stem
        if path.stem == name + "Test" or word.search(text):
            naming.append(test)
    if not naming:
        used = [t for t in tests if t.rsplit(".", 1)[0] == package]
        return used, f"{len(used)} of the package/0"
    used = naming
    if len(naming) > MAX_TESTS:
        near = [t for t in naming if t.startswith(package + ".")]
        near += [t for t, stem in tests.items()
                 if stem.startswith(name) and stem.endswith("Test") and t not in near]
        used = near or naming[:MAX_TESTS]
    return used, f"{len(used)}/{len(naming)}"


def run_class(fqcn, deadline):
    """Returns (status text or None, mutation elements, is tool error, "used/naming" tests)."""
    path = fqcn.replace(".", "/")
    if not Path("target/classes", path + ".class").exists():
        return "not mutable (no class file)", [], False, ""
    tests, used = select_tests(fqcn)
    if not tests:
        return "NOT TESTED: no test", [], False, used
    reports = OUT / fqcn
    reports.mkdir()
    targets = ",".join(t + suffix for t in tests for suffix in ("", "$*"))
    limit = time.monotonic() + CLASS_SECONDS
    code = maven(["org.pitest:pitest-maven:mutationCoverage", f"-DtargetClasses={fqcn},{fqcn}$*",
                  f"-DtargetTests={targets}", f"-DreportsDirectory={reports.resolve()}"],
                 reports / "maven.log", min(deadline, limit))
    if code is None:
        return (CLASS_LIMIT if limit < deadline else NOT_REACHED), [], False, used
    log = (reports / "maven.log").read_text(errors="replace")
    if code != 0:
        print(log[-6000:])
        return f"TOOL ERROR: mvn exit {code}, see maven.log", [], True, used
    try:
        mutations = ET.parse(reports / "mutations.xml").getroot().findall("mutation")
    except (OSError, ET.ParseError) as error:
        # Without any mutation PIT succeeds and may write no report; it says so in the log.
        if isinstance(error, FileNotFoundError) and re.search(r"Generated 0 mutations|No mutations found", log):
            return "not mutable (no mutations generated)", [], False, used
        print(log[-6000:])
        return f"TOOL ERROR: report missing or unreadable ({type(error).__name__})", [], True, used
    if not mutations:
        return "not mutable (no mutations generated)", [], False, used
    broken = sum(m.get("status") in BROKEN for m in mutations)
    if broken:
        print(log[-6000:])
        return f"TOOL ERROR: {broken} mutants without a result", mutations, True, used
    executed = [m.get("status") for m in mutations if m.get("status") != "NO_COVERAGE"]
    crashed = sum(status in CRASHED for status in executed)
    if executed and not {"KILLED", "SURVIVED", "TIMED_OUT"} & set(executed):
        print(log[-6000:])
        return f"TOOL ERROR: no result for any of {len(executed)} executed mutants", mutations, True, used
    if crashed:
        print(f"::warning::{fqcn}: {crashed} mutants crashed (run or memory error)")
    if re.search(r"\bRan 0 tests\b", log):  # PIT's statistics: no test reaches any mutant
        return "NOT TESTED: no test executes it", mutations, False, used
    return None, mutations, False, used


def write_pending(classes):
    (OUT / "pending.txt").write_text("".join(c + "\n" for c in classes), encoding="utf-8")


def report(lines):
    summary = "\n".join(lines) + "\n"
    (OUT / "summary.md").write_text(summary, encoding="utf-8")
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as step:
            step.write(summary)
    print(summary)


def mutate(options, carried, deadline):
    """Runs everything and reports; returns the exit code."""
    base, rule = select_base(options.base, options.last_green)
    changed = git("diff", "--name-only", "--diff-filter=d", base, "HEAD", "--", MAIN).splitlines()
    changed = [f[len(MAIN):-len(".java")].replace("/", ".") for f in changed if f.endswith(".java")]
    carried = [c for c in carried if Path(MAIN, c.replace(".", "/") + ".java").exists()]
    classes = list(dict.fromkeys(carried + changed))
    pending = list(classes)  # shrinks as classes are done, so an abort loses nothing
    write_pending(pending)
    print(f"Rule: {rule}; {len(carried)} carried over, {len(classes)} classes in total", flush=True)

    head = ["## Mutation tests", "", f"Selection: {rule}; {len(carried)} classes carried over "
            "from an earlier run.", ""]
    if not classes:
        report(head + ["No production class changed, nothing to mutate."])
        return 0
    code = maven(["test-compile"], OUT / "compile.log", deadline)
    if code != 0:
        print((OUT / "compile.log").read_text(errors="replace")[-6000:])
        print("::error::Mutation tool errors: compile")
        report(head + [f"**TOOL ERROR: test-compile failed** "
                       f"({'time budget' if code is None else f'mvn exit {code}'})."])
        return 1

    rows = ["| Class | Tests used/naming | Mutants | Killed | Survived | No coverage | Timed out "
            "| Crashed | Other | Seconds |", "|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|"]
    listed, errors, untested, limited = [], [], [], []
    tested = unmutable = 0
    for fqcn in classes:
        start = time.monotonic()
        if start >= deadline:
            status, mutations, error, used = NOT_REACHED, [], False, ""
        else:
            status, mutations, error, used = run_class(fqcn, deadline)
        seconds = round(time.monotonic() - start)
        print(f"{fqcn}: {status or f'{len(mutations)} mutants'} ({seconds} s)", flush=True)
        if status != NOT_REACHED:
            pending.remove(fqcn)
            write_pending(pending)
        if error:
            errors.append(fqcn)
        elif status == CLASS_LIMIT:
            limited.append(fqcn)
        elif status and status.startswith("NOT TESTED"):
            untested.append(fqcn)
        elif status and status.startswith("not mutable"):
            unmutable += 1
        elif not status:
            tested += 1
        cells = [""] * 7
        if mutations:
            counts = [sum(m.get("status") == c for m in mutations) for c in COLUMNS]
            crashed = sum(m.get("status") in CRASHED for m in mutations)
            cells = [len(mutations), *counts, crashed, len(mutations) - sum(counts) - crashed]
        label = f"{fqcn}: {status}" if status else fqcn
        rows.append(f"| {label} | " + " | ".join(map(str, [used, *cells, seconds])) + " |")
        for m in mutations:
            if m.get("status") in ("SURVIVED", "NO_COVERAGE"):
                source = m.findtext("mutatedClass").split("$")[0].rsplit(".", 1)[0]
                listed.append(f"- {m.get('status')} `{MAIN}{source.replace('.', '/')}/"
                              f"{m.findtext('sourceFile')}:{m.findtext('lineNumber')}` "
                              f"{m.findtext('mutator').rsplit('.', 1)[-1]}: {m.findtext('description')}")

    head.append(f"**{tested} classes tested, {len(untested) + len(limited)} not tested, "
                f"{len(pending)} {'carried over to the next run' if SCHEDULED else 'not reached'}, "
                f"{len(errors)} in error** "
                f"({unmutable} not mutable).")
    lines = head + [""] + rows
    if listed:
        lines += ["", "### Surviving and uncovered mutants", "", *listed[:MAX_LISTED]]
        if len(listed) > MAX_LISTED:
            lines.append(f"\n... and {len(listed) - MAX_LISTED} more, see the HTML reports.")
    for kind, text, names in (("warning", "Not tested, no test", untested),
                              ("warning", "Not tested, over the class limit", limited),
                              ("warning", ("Carried over" if SCHEDULED else "Not reached") + " (time budget)", pending),
                              ("error", "Mutation tool errors", errors)):
        if names:
            print(f"::{kind}::{text}: {', '.join(names)}")
    report(lines)
    return 1 if errors else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", default="", help="base given by hand, must be an ancestor")
    parser.add_argument("--last-green", default="", help="commit of the last green scheduled run")
    parser.add_argument("--pending", help="pending.txt of an earlier run, taken first")
    parser.add_argument("--budget-minutes", type=float, default=45)
    options = parser.parse_args()
    deadline = time.monotonic() + options.budget_minutes * 60
    pending = Path(options.pending).resolve() if options.pending else None
    os.chdir(git("rev-parse", "--show-toplevel"))
    # read before OUT is cleared, it may be the file of the previous local run
    missing = pending is not None and not pending.is_file()
    carried = pending.read_text(encoding="utf-8").split() if pending and not missing else []
    shutil.rmtree(OUT, ignore_errors=True)
    OUT.mkdir(parents=True)
    write_pending(carried)
    (OUT / "summary.md").write_text("## Mutation tests\n\nAborted before any result.\n",
                                    encoding="utf-8")
    try:
        if missing:
            raise ValueError(f"--pending {options.pending!r} is not a file")
        return mutate(options, carried, deadline)
    except ValueError as error:
        print(f"::error::{error}")
        report(["## Mutation tests", "", f"**TOOL ERROR:** {error}"])
        return 2


if __name__ == "__main__":
    sys.exit(main())
