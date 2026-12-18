#!/usr/bin/env python3
"""Holds the migrations of a pull request to those of its base.

Flyway keeps a checksum of each migration that it applied, of its lines with their comments,
and `migrate` refuses, in 4, a database whose checksum of a version is not that of its file. A
migration that is in `main` has been applied by every database that runs `main`: changed,
renamed or deleted after that, it leaves each of them refused, and no test sees it, since each
test makes its database anew. So this script fails when, between a base and what is to be
merged into it:

  - a file of a directory of migrations of the base is changed, even in a comment, renamed or
    deleted;
  - a new file of one is not named as Flyway applies a migration, ``V<version>__<name>.sql``:
    Flyway would leave it out with no word;
  - a new migration has a version that is not above every one of its directory in the base. A
    database made anew applies the migrations in the order of their versions, and the tests
    pass; one that has the base applied refuses it, as a migration below its own version that
    it never applied.

A directory that the base does not have, the migrations of a new schema, is held to the second
rule alone. A migration that the pull request brings, and changes before it is merged, is not
seen: that is allowed, and the guide says what it does to a database migrated from the branch.

In CI, a pull request is checked out as the commit that merges it into its base, and that
commit is the head, its first parent the base, as the base is when the job runs. By hand, the
base is where the branch left `main` (``git merge-base origin/main HEAD``), and not `main` as it
is now, whose new migrations the branch would seem to have deleted.

Usage: check_migrations.py <base> [<head>]   (revisions of git; the head is HEAD by default)
Ends in 0 when the migrations hold, in 1 when they do not, in 2 when a revision cannot be read.
"""

import re
import subprocess
import sys
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parent.parent

# The migrations that the application ships, by the directory of each schema. Those of the
# tests are not applied to any database that is kept.
MIGRATION = re.compile(
    r"^(?P<directory>modules/[^/]+/src/main/resources/db/migration/[^/]+)/(?P<name>.+)$"
)
VERSIONED = re.compile(r"^V(?P<version>\d+(?:[._]\d+)*)__[^/]+\.sql$")


class UnreadableRevision(Exception):
    pass


def version(name):
    """The version of a migration by the name of its file, as numbers, or None."""
    match = VERSIONED.match(PurePosixPath(name).name)
    if match is None:
        return None
    return tuple(int(part) for part in re.split(r"[._]", match["version"]))


def shown(numbers):
    return "V" + ".".join(str(number) for number in numbers)


def check(base, head):
    """What does not hold between the migrations of a base and of a head, as lines.

    Each is a dictionary of (directory, name) to the id of the content of the file.
    """
    problems = []
    renamed = set()
    for (directory, name), content in sorted(base.items()):
        if (directory, name) in head:
            if head[(directory, name)] != content:
                problems.append(
                    f"{directory}/{name}: changed since the base, where it may have been applied: "
                    "a database that has it applied refuses it. Put the change in a new migration"
                )
            continue
        same = [
            other
            for (where, other) in sorted(head)
            if where == directory
            and (where, other) not in base
            and version(other) is not None
            and version(other) == version(name)
        ]
        if same:
            renamed.add((directory, same[0]))
            problems.append(
                f"{directory}/{name}: renamed to {same[0]} since the base: a database that has "
                "it applied refuses it, by the name of its version"
            )
        else:
            problems.append(
                f"{directory}/{name}: deleted since the base: a database that has it applied "
                "refuses a migration that is not there"
            )

    last = {}
    for directory, name in base:
        numbers = version(name)
        if numbers is not None:
            last[directory] = max(last.get(directory, numbers), numbers)

    for directory, name in sorted(head):
        if (directory, name) in base or (directory, name) in renamed:
            continue
        numbers = version(name)
        if numbers is None:
            problems.append(
                f"{directory}/{name}: not named as a migration that Flyway applies, "
                "V<version>__<name>.sql, which it would leave out with no word"
            )
        elif directory in last and numbers <= last[directory]:
            problems.append(
                f"{directory}/{name}: version {shown(numbers)} is not above "
                f"{shown(last[directory])}, the last of the base: a database that has the "
                "base applied refuses it. Give it the version after the last"
            )
    return problems


def migrations_at(root, revision):
    """The migrations of a revision: (directory, name) to the id of the content of each file."""
    resolved = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "--verify", "--quiet", "--end-of-options",
         f"{revision}^{{commit}}"],
        capture_output=True,
        text=True,
    )
    if resolved.returncode != 0:
        raise UnreadableRevision(f"{revision} is not a commit of this repository")
    listed = subprocess.run(
        ["git", "-C", str(root), "ls-tree", "-r", "-z", "--full-tree", resolved.stdout.strip()],
        capture_output=True,
    )
    if listed.returncode != 0:
        raise UnreadableRevision(f"the files of {revision}: {listed.stderr.decode().strip()}")
    files = {}
    for entry in listed.stdout.decode("utf-8").split("\0"):
        if not entry:
            continue
        about, path = entry.split("\t", 1)
        match = MIGRATION.match(path)
        if match is not None:
            files[(match["directory"], match["name"])] = about.split()[2]
    return files


def run(root, arguments):
    if len(arguments) not in (1, 2):
        print("usage: check_migrations.py <base> [<head>]", file=sys.stderr)
        return 2
    base_revision = arguments[0]
    head_revision = arguments[1] if len(arguments) == 2 else "HEAD"
    try:
        base = migrations_at(root, base_revision)
        head = migrations_at(root, head_revision)
    except UnreadableRevision as unreadable:
        print(f"error: {unreadable}", file=sys.stderr)
        return 2
    problems = check(base, head)
    for problem in problems:
        print(f"error: {problem}", file=sys.stderr)
    if problems:
        print(f"{len(problems)} of the migrations do not hold to those of the base.", file=sys.stderr)
        return 1
    directories = {directory for directory, _ in head}
    print(
        f"{len(base)} migrations of the base as they were, {len(head) - len(base)} new, "
        f"in {len(directories)} directories."
    )
    return 0


def main():
    return run(ROOT, sys.argv[1:])


if __name__ == "__main__":
    sys.exit(main())
