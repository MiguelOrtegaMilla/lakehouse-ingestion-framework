#!/usr/bin/env python3
"""Holds the links between the documents of the repository to what is there.

The documents point at each other by path and by heading: the README at the guide, the guide at
a decision record, a runbook at a section of the discovery. A file that is moved, or a heading
that is written again, leaves those links pointing at nothing, and no test reads a document. So
this script fails when a link of a Markdown file that git tracks:

  - names a path that git does not track, as a file or as a directory. A file that is there on
    one machine and ignored by git, as a profile of one's own, is not there for a reader;
  - names a heading that its document does not have, by the anchor that GitHub gives a heading:
    its text in lower case, with no punctuation but hyphens and underscores, a hyphen for each
    space, and `-1`, `-2` after it for a heading that is there more than once.

What it does not look at: a link with a scheme (`https:`, `mailto:`), which would need the
network and fail with it; an anchor of a file that is not Markdown, as a line of a source file;
and what is inside a block of code or a span of code, which is no link.

Usage: check_links.py [<file>…]   (Markdown files, from the root; every tracked one by default)
Ends in 0 when every link holds, in 1 when one does not, in 2 when git cannot list the files.
"""

import posixpath
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parent.parent

FENCE = re.compile(r"^\s{0,3}(```+|~~~+)")
HEADING = re.compile(r"^ {0,3}#{1,6}\s+(.*?)\s*#*\s*$")
CODE_SPAN = re.compile(r"(`+)(.+?)\1")
# The target of an inline link or of an image, and of a reference at the start of a line.
INLINE = re.compile(r"\]\(\s*<?([^)\s>]+)>?(?:\s+\"[^\"]*\")?\s*\)")
REFERENCE = re.compile(r"^ {0,3}\[[^\]]+\]:\s*<?(\S+?)>?(?:\s|$)")
SCHEME = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")


def prose(text):
    """The lines of a document that are not of a block of code, each with its number."""
    fence = None
    for number, line in enumerate(text.splitlines(), start=1):
        opened = FENCE.match(line)
        if fence is None:
            if opened:
                fence = opened[1]
            else:
                yield number, line
        elif opened and opened[1][0] == fence[0] and len(opened[1]) >= len(fence):
            fence = None


def slug(heading):
    """The anchor that GitHub gives a heading, before the count of those that are the same."""
    text = re.sub(r"!?\[([^\]]*)\]\([^)]*\)", r"\1", heading)  # a link is its text
    text = re.sub(r"[`*]", "", text).strip().lower()
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


def anchors(text):
    """Every anchor of a document, those of the headings that are there more than once too."""
    seen = {}
    found = set()
    for _, line in prose(text):
        heading = HEADING.match(line)
        if heading is None:
            continue
        base = slug(heading[1])
        count = seen.get(base, 0)
        seen[base] = count + 1
        found.add(base if count == 0 else f"{base}-{count}")
    return found


def links(text):
    """The targets of the links of a document, each with the number of its line."""
    for number, line in prose(text):
        bare = CODE_SPAN.sub("", line)
        reference = REFERENCE.match(bare)
        if reference:
            yield number, reference[1]
        for inline in INLINE.finditer(bare):
            yield number, inline[1]


def check(documents, tracked):
    """What does not hold of the links of some documents, as lines.

    `documents` is a dictionary of the path of each, from the root, to its text; `tracked`, the
    paths that git tracks, among them every Markdown file that a link may name a heading of,
    which is read from `documents` or, if it is not one of them, from the disk.
    """
    directories = {path[:index] for path in tracked for index in range(len(path)) if path[index] == "/"}
    directories.add(".")
    cache = {}

    def anchors_of(path):
        if path not in cache:
            text = documents[path] if path in documents else (ROOT / path).read_text("utf-8")
            cache[path] = anchors(text)
        return cache[path]

    problems = []
    for document in sorted(documents):
        for number, link in links(documents[document]):
            if SCHEME.match(link):
                continue
            path, _, anchor = link.partition("#")
            path, anchor = unquote(path), unquote(anchor)
            if not path:
                target = document
            elif path.startswith("/"):
                target = posixpath.normpath(path.lstrip("/"))
            else:
                target = posixpath.normpath(posixpath.join(posixpath.dirname(document), path))
            if target not in tracked and target not in directories:
                problems.append(
                    f"{document}:{number}: the link {link} names {target}, which git does not "
                    "track: a reader of the repository finds nothing there"
                )
            elif anchor and target.endswith(".md") and anchor not in anchors_of(target):
                problems.append(
                    f"{document}:{number}: the link {link} names a heading that {target} does "
                    f"not have (#{anchor}): it was written again, or moved"
                )
    return problems


def tracked_files(root):
    listed = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, capture_output=True, text=True, check=False
    )
    if listed.returncode != 0:
        raise RuntimeError(listed.stderr.strip() or "git ls-files failed")
    return {path for path in listed.stdout.split("\0") if path}


def run(root, arguments):
    try:
        tracked = tracked_files(root)
    except (OSError, RuntimeError) as unreadable:
        print(f"error: the files of the repository could not be listed: {unreadable}", file=sys.stderr)
        return 2
    names = arguments or sorted(path for path in tracked if path.endswith(".md"))
    documents = {}
    for name in names:
        path = root / name
        if not path.is_file():
            print(f"error: {name} is not a file of the repository", file=sys.stderr)
            return 2
        documents[posixpath.normpath(name)] = path.read_text("utf-8")
    problems = check(documents, tracked)
    for problem in problems:
        print(f"error: {problem}", file=sys.stderr)
    if problems:
        print(f"{len(problems)} links of the documents point at nothing.", file=sys.stderr)
        return 1
    count = sum(
        1 for text in documents.values() for _, link in links(text) if not SCHEME.match(link)
    )
    print(f"{count} links between the files of the repository, in {len(documents)} documents, hold.")
    return 0


def main():
    return run(ROOT, sys.argv[1:])


if __name__ == "__main__":
    sys.exit(main())
