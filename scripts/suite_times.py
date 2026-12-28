#!/usr/bin/env python3
"""The time that each suite of tests took, from the JUnit reports that sbt writes.

CI runs the tests of integration-tests in parts of their own, each a group of suites that takes
about as long as the others (.github/workflows/ci.yml). This script says how long each suite
took, so that the groups can be made again when they drift:

  - as a table in the summary of the job, when GITHUB_STEP_SUMMARY is set;
  - as one notice on the job, which the API of the checks gives to whoever reads it, with no
    token for a public repository, where the log of a job needs one. GitHub keeps the first 4096
    characters of the message of a notice, so the notice has the total first, each suite by the
    name of its class, and as many as fit, the longest first;
  - on its standard output, a line for each suite.

With a budget, it says besides when the suites took more than it, as a warning on the job: a
group that grows is seen there before it takes the time that its job has, and not when the job
is cut. It is a warning and no failure, since the same suites take longer on some runners than
on others.

What a job is cut by is not the time of its suites alone: the step that runs them starts sbt,
compiles the tests, and starts and stops what each suite needs, which is a minute and a half
for a part of a few suites and some four for one of a hundred. So where the step says when it
started (SUITES_STARTED_AT, in seconds since the epoch, which the workflow sets as the step
starts), the budget is of the whole step, measured from then to now, and the notice and the
summary say that time beside that of the suites. Without it the budget is of the suites alone.

It says besides which tests failed, as errors on the job, one for each suite that has one, with
the name of each test and the start of what it failed with: what the log of the job says, for
whoever reads the checks with no token. GitHub keeps ten errors of a step, so the tenth is of
the suites that are left, by their names.

It reads every TEST-*.xml under the directories that it is given. A suite with no report did not
run, and a directory with none is not an error: the job that called it may have failed before
its tests.

Usage: scripts/suite_times.py [--budget <seconds>] <directory>...
"""

import argparse
import glob
import os
import sys
import time
import xml.etree.ElementTree as ET

TITLE = "Time of each suite"
OVER_BUDGET_TITLE = "Suites over their budget"
FAILED_TITLE = "Tests that failed"

# The errors that GitHub keeps of a step, and what is said of what a test failed with.
ERRORS_KEPT = 10
WHY_LIMIT = 300

# What GitHub keeps of the message of a notice, and room for what says how many were left out.
NOTICE_LIMIT = 4096
LEFT_OUT_ROOM = 64

# Where the step that ran the suites says when it started, in seconds since the epoch.
STARTED_AT = "SUITES_STARTED_AT"


def reports(directories):
    """(name, element) of each suite reported under the directories, in the order of its file."""
    for directory in directories:
        for path in sorted(glob.glob(os.path.join(directory, "TEST-*.xml"))):
            root = ET.parse(path).getroot()
            for suite in [root] if root.tag == "testsuite" else root.iter("testsuite"):
                yield suite.get("name") or os.path.basename(path), suite


def suites(directories):
    """(seconds, suite, tests) of each suite reported under the directories, the longest first."""
    found = [
        (float(suite.get("time", "0")), name, int(suite.get("tests", "0")))
        for name, suite in reports(directories)
    ]
    return sorted(found, key=lambda suite: (-suite[0], suite[1]))


def failed(directories):
    """(suite, [(test, why)]) of each suite with a test that failed or was aborted, by its name."""
    found = {}
    for name, suite in reports(directories):
        for case in suite.iter("testcase"):
            for why in list(case.iter("failure")) + list(case.iter("error")):
                said = " ".join((why.get("message") or why.text or "").split())
                found.setdefault(name, []).append((case.get("name") or "", said))
    return sorted(found.items())


def failures(found, kept=ERRORS_KEPT, limit=NOTICE_LIMIT):
    """The message of each error: one for a suite, and the last for the suites that are left."""

    def of(name, tests):
        said = [f"{name.rsplit('.', 1)[-1]}: {len(tests)} failed"]
        for index, (test, why) in enumerate(tests):
            line = f"- {test}: {why[:WHY_LIMIT]}"
            if len("\n".join(said + [line])) > limit - LEFT_OUT_ROOM:
                said.append(f"and {len(tests) - index} more")
                break
            said.append(line)
        return "\n".join(said)

    if len(found) <= kept:
        return [of(name, tests) for name, tests in found]
    rest = found[kept - 1 :]
    names = ", ".join(f"{name.rsplit('.', 1)[-1]} ({len(tests)})" for name, tests in rest)
    return [of(name, tests) for name, tests in found[: kept - 1]] + [
        (f"and {len(rest)} more suites: " + names)[:limit]
    ]


def lines(found):
    """A line for each suite, and one for them all."""
    total = sum(seconds for seconds, _, _ in found)
    return [f"{seconds:8.1f} s  {name} ({tests})" for seconds, name, tests in found] + [
        f"{total:8.1f} s  {len(found)} suites"
    ]


def table(found, elapsed=None):
    """The summary of the job: a table of Markdown."""
    rows = [f"| {name} | {tests} | {seconds:.1f} |" for seconds, name, tests in found]
    total = sum(seconds for seconds, _, _ in found)
    step = [] if elapsed is None else [f"| the step that ran them | | {elapsed:.1f} |"]
    return "\n".join(
        [f"### {TITLE}", "", "| Suite | Tests | Seconds |", "|---|---:|---:|"]
        + rows
        + [f"| {len(found)} suites | | {total:.1f} |"]
        + step
        + [""]
    )


def notice(found, limit=NOTICE_LIMIT, elapsed=None):
    """The message of the notice: the total, and then as many suites as fit, the longest first."""
    total = sum(seconds for seconds, _, _ in found)
    step = "" if elapsed is None else f", {elapsed:.1f} s the step that ran them"
    said = [f"{len(found)} suites, {total:.1f} s{step}"]
    for index, (seconds, name, _) in enumerate(found):
        line = f"{seconds:7.1f} s  {name.rsplit('.', 1)[-1]}"
        if len("\n".join(said + [line])) > limit - LEFT_OUT_ROOM:
            rest = found[index:]
            said.append(f"and {len(rest)} more, {sum(s for s, _, _ in rest):.1f} s")
            break
        said.append(line)
    return "\n".join(said)


def over_budget(found, budget, elapsed=None):
    """What says that the suites took more than their budget, or None if they did not.

    The budget is of the step that ran them, where it is known how long that took: the suites,
    and what running them costs besides. Of the suites alone, where it is not.
    """
    total = sum(seconds for seconds, _, _ in found)
    again = "share the suites between the parts again, by the time of each"
    if budget is None:
        return None
    if elapsed is None:
        if total <= budget:
            return None
        return f"{len(found)} suites took {total:.1f} s, more than the {budget:.1f} s that they have: {again}"
    if elapsed <= budget:
        return None
    return (
        f"the step that ran {len(found)} suites took {elapsed:.1f} s, {total:.1f} s of them the "
        f"suites, more than the {budget:.1f} s that it has: {again}"
    )


def elapsed_since(started_at, now):
    """How long ago the step started, by what it said; None if it said nothing that is a time."""
    try:
        started = float(started_at)
    except (TypeError, ValueError):
        return None
    if not 0.0 < started <= now:
        return None
    return now - started


def escaped(text):
    """Text as the message of a command of a workflow takes it: one line."""
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def main(directories, budget=None):
    found = suites(directories)
    if not found:
        print("no report of a suite under " + ", ".join(directories))
        return 0
    elapsed = elapsed_since(os.environ.get(STARTED_AT), time.time())
    said = lines(found)
    print("\n".join(said))
    print(f"::notice title={TITLE}::" + escaped(notice(found, elapsed=elapsed)))
    over = over_budget(found, budget, elapsed)
    if over:
        print(f"::warning title={OVER_BUDGET_TITLE}::" + escaped(over))
    for message in failures(failed(directories)):
        print(f"::error title={FAILED_TITLE}::" + escaped(message))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as out:
            out.write(table(found, elapsed) + "\n")
    return 0


def positive_seconds(text):
    """A budget: a number of seconds over zero."""
    try:
        seconds = float(text)
    except ValueError:
        seconds = 0.0
    if not 0.0 < seconds < float("inf"):
        raise argparse.ArgumentTypeError(f"not a number of seconds over zero: {text}")
    return seconds


def arguments(given):
    """The directories and the budget of a command line; a line that is not one ends in 2."""
    parser = argparse.ArgumentParser(
        prog="scripts/suite_times.py",
        usage="scripts/suite_times.py [--budget <seconds>] <directory>...",
        allow_abbrev=False,
    )
    parser.add_argument("--budget", type=positive_seconds, default=None)
    parser.add_argument("directories", nargs="+")
    parsed = parser.parse_args(given)
    return parsed.directories, parsed.budget


if __name__ == "__main__":
    sys.exit(main(*arguments(sys.argv[1:])))
