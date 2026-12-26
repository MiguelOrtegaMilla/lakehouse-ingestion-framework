"""Tests of check_links.py: python3 -m unittest discover -s scripts"""

import contextlib
import io
import subprocess
import tempfile
import unittest
from pathlib import Path

import check_links as links

GUIDE = "docs/guide.md"
TRACKED = {"README.md", GUIDE, "docs/adr/0001-a-decision.md", "conf/sources/orders.yaml"}


class SlugTest(unittest.TestCase):
    def test_a_heading_is_its_text_in_lower_case_with_a_hyphen_for_each_space(self):
        self.assertEqual(links.slug("Run the demo"), "run-the-demo")

    def test_punctuation_goes_and_hyphens_and_underscores_stay(self):
        self.assertEqual(
            links.slug("14.1 Exit codes: `max_batch_range`, and reset-state"),
            "141-exit-codes-max_batch_range-and-reset-state",
        )

    def test_a_dash_between_two_spaces_leaves_both_hyphens(self):
        self.assertEqual(links.slug("Checkpoint A — minimum"), "checkpoint-a--minimum")

    def test_a_link_in_a_heading_is_its_text(self):
        self.assertEqual(links.slug("As [ADR-0004](adr/0004.md) says"), "as-adr-0004-says")


class AnchorsTest(unittest.TestCase):
    def test_a_heading_that_is_there_twice_has_a_count_after_the_first(self):
        self.assertEqual(
            links.anchors("# Do\n\ntext\n\n## Do\n\n### Do\n"), {"do", "do-1", "do-2"}
        )

    def test_a_comment_of_a_block_of_code_is_no_heading(self):
        self.assertEqual(links.anchors("# Run\n\n```bash\n# not a heading\n```\n"), {"run"})


class LinksTest(unittest.TestCase):
    def test_inline_links_images_and_references_are_found_with_their_lines(self):
        text = "See [a](a.md) and ![b](b.png \"title\").\n\n[c]: <c.md#here>\n"
        self.assertEqual(list(links.links(text)), [(1, "a.md"), (1, "b.png"), (3, "c.md#here")])

    def test_what_is_in_code_is_no_link(self):
        text = "As `x[0](y)` does.\n\n```scala\nval a = b[1](c)\n```\n\n~~~\n[d](e.md)\n~~~\n"
        self.assertEqual(list(links.links(text)), [])

    def test_a_block_ends_with_a_fence_of_its_own_kind_and_length(self):
        text = "````\n```\n[a](a.md)\n```\n````\n[b](b.md)\n"
        self.assertEqual(list(links.links(text)), [(6, "b.md")])


class CheckTest(unittest.TestCase):
    def check(self, text, others=None):
        return links.check({GUIDE: text, **(others or {})}, TRACKED)

    def test_links_to_tracked_files_directories_and_headings_hold(self):
        text = (
            "# Guide\n\n## How it runs\n\n"
            "[the README](../README.md), [a record](adr/0001-a-decision.md), "
            "[the sources](../conf/sources), [above](#how-it-runs), [root](/README.md)\n"
        )
        self.assertEqual(self.check(text), [])

    def test_a_link_with_a_scheme_is_not_looked_at(self):
        self.assertEqual(self.check("[x](https://example.org/gone) [y](mailto:a@example.org)"), [])

    def test_a_path_that_git_does_not_track_does_not_hold(self):
        problems = self.check("one\n\n[the profile](../conf/app/local.yaml)\n")

        self.assertEqual(len(problems), 1)
        self.assertIn(f"{GUIDE}:3: the link ../conf/app/local.yaml names conf/app/local.yaml", problems[0])
        self.assertIn("git does not track", problems[0])

    def test_a_link_out_of_the_repository_does_not_hold(self):
        self.assertEqual(len(self.check("[x](../../elsewhere.md)")), 1)

    def test_a_heading_that_the_document_does_not_have_does_not_hold(self):
        problems = self.check("# Guide\n\n[below](#how-it-ran)\n")

        self.assertEqual(len(problems), 1)
        self.assertIn(f"names a heading that {GUIDE} does not have (#how-it-ran)", problems[0])

    def test_a_heading_of_another_document_is_read_from_it(self):
        readme = {"README.md": "# Project\n\n## Run the demo\n"}

        self.assertEqual(self.check("[demo](../README.md#run-the-demo)", readme), [])
        self.assertEqual(len(self.check("[demo](../README.md#the-demo)", readme)), 1)

    def test_an_anchor_of_a_file_that_is_not_markdown_is_not_looked_at(self):
        self.assertEqual(self.check("[a line](../conf/sources/orders.yaml#L12)"), [])

    def test_a_path_written_with_escapes_is_the_path(self):
        self.assertEqual(self.check("[a record](adr/0001-a%2Ddecision.md)"), [])


class RunTest(unittest.TestCase):
    def repository(self, files):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        subprocess.run(["git", "init", "-q"], cwd=root, check=True)
        for name, text in files.items():
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, "utf-8")
        subprocess.run(["git", "add", "-A"], cwd=root, check=True)
        return root

    def run_in(self, root, arguments=()):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = links.run(root, list(arguments))
        return code, out.getvalue(), err.getvalue()

    def test_every_tracked_document_is_checked_and_what_holds_ends_in_0(self):
        root = self.repository({"README.md": "[guide](docs/guide.md#run)", GUIDE: "# Run\n"})

        code, out, _ = self.run_in(root)

        self.assertEqual(code, 0)
        self.assertIn("1 links between the files of the repository, in 2 documents, hold.", out)

    def test_a_link_at_nothing_ends_in_1_and_says_where(self):
        root = self.repository({"README.md": "[guide](docs/guide.md#walk)", GUIDE: "# Run\n"})

        code, _, err = self.run_in(root)

        self.assertEqual(code, 1)
        self.assertIn("error: README.md:1: the link docs/guide.md#walk", err)
        self.assertIn("1 links of the documents point at nothing.", err)

    def test_a_file_that_is_there_and_not_tracked_is_not_there_for_a_reader(self):
        root = self.repository({"README.md": "[notes](notes.md)"})
        (root / "notes.md").write_text("# Notes\n", "utf-8")

        self.assertEqual(self.run_in(root)[0], 1)

    def test_only_the_documents_that_are_named_are_checked(self):
        root = self.repository({"README.md": "[gone](gone.md)", GUIDE: "# Run\n"})

        self.assertEqual(self.run_in(root, [GUIDE])[0], 0)

    def test_a_directory_that_is_no_repository_ends_in_2(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)

        code, _, err = self.run_in(Path(directory.name))

        self.assertEqual(code, 2)
        self.assertIn("could not be listed", err)


if __name__ == "__main__":
    unittest.main()
