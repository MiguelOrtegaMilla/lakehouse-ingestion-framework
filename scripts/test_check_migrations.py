"""Tests of check_migrations.py: python3 -m unittest discover -s scripts"""

import contextlib
import io
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

import check_migrations as migrations

CONTROL = "modules/engine/src/main/resources/db/migration/control"
VIEWS = "modules/engine/src/main/resources/db/migration/observability"


def files(*paths):
    """Migrations as the check is given them, each with a content of its own."""
    return {(directory, name): f"{directory}/{name}" for directory, name in paths}


class CheckTest(unittest.TestCase):
    BASE = files((CONTROL, "V1__control_schema.sql"), (CONTROL, "V2__processed_file.sql"))

    def check(self, head, base=None):
        return migrations.check(self.BASE if base is None else base, head)

    def test_the_migrations_of_the_base_as_they_were_and_the_next_version_hold(self):
        self.assertEqual(self.check({**self.BASE, **files((CONTROL, "V3__backfill.sql"))}), [])

    def test_a_migration_of_the_base_changed_even_in_a_comment_does_not_hold(self):
        head = {**self.BASE, (CONTROL, "V2__processed_file.sql"): "the same, with a comment more"}

        problems = self.check(head)

        self.assertEqual(len(problems), 1)
        self.assertIn(f"{CONTROL}/V2__processed_file.sql: changed since the base", problems[0])

    def test_a_migration_of_the_base_deleted_does_not_hold(self):
        head = files((CONTROL, "V1__control_schema.sql"))

        problems = self.check(head)

        self.assertEqual(len(problems), 1)
        self.assertIn(f"{CONTROL}/V2__processed_file.sql: deleted since the base", problems[0])

    def test_a_migration_of_the_base_renamed_is_said_once_by_its_new_name(self):
        head = {
            (CONTROL, "V1__control_schema.sql"): self.BASE[(CONTROL, "V1__control_schema.sql")],
            (CONTROL, "V2__processed_files.sql"): self.BASE[(CONTROL, "V2__processed_file.sql")],
        }

        problems = self.check(head)

        self.assertEqual(len(problems), 1)
        self.assertIn("V2__processed_file.sql: renamed to V2__processed_files.sql", problems[0])

    def test_a_new_migration_at_the_version_of_the_last_of_the_base_does_not_hold(self):
        # Two branches that each took the next version: the second to be merged.
        problems = self.check({**self.BASE, **files((CONTROL, "V2__reconciliation.sql"))})

        self.assertEqual(len(problems), 1)
        self.assertIn("V2__reconciliation.sql: version V2 is not above V2", problems[0])

    def test_a_new_migration_below_the_last_of_the_base_does_not_hold(self):
        # A database made anew applies it in its order; one that has the base applied refuses it.
        base = files((CONTROL, "V1__control_schema.sql"), (CONTROL, "V3__backfill.sql"))

        problems = self.check({**base, **files((CONTROL, "V2__processed_file.sql"))}, base)

        self.assertEqual(len(problems), 1)
        self.assertIn("V2__processed_file.sql: version V2 is not above V3", problems[0])

    def test_the_last_of_the_base_is_its_highest_version_and_not_the_last_listed(self):
        # As git lists them: V10 to V14 come before V9.
        base = files((CONTROL, "V10__reconciliation.sql"), (CONTROL, "V9__failed_file.sql"))

        problems = self.check({**base, **files((CONTROL, "V10__compaction.sql"))}, base)

        self.assertEqual(len(problems), 1)
        self.assertIn("V10__compaction.sql: version V10 is not above V10", problems[0])

    def test_a_migration_deleted_is_not_taken_for_one_of_its_version_in_another_directory(self):
        base = {**self.BASE, **files((VIEWS, "V1__the_reader_of_the_views.sql"))}
        head = {
            **files((CONTROL, "V1__control_schema.sql"), (VIEWS, "V2__lineage.sql")),
            (VIEWS, "V1__the_reader_of_the_views.sql"): base[(VIEWS, "V1__the_reader_of_the_views.sql")],
        }

        problems = self.check(head, base)

        self.assertEqual(len(problems), 1)
        self.assertIn(f"{CONTROL}/V2__processed_file.sql: deleted since the base", problems[0])

    def test_versions_are_compared_as_numbers(self):
        base = files((CONTROL, "V9__failed_file.sql"))
        head = {**base, **files((CONTROL, "V10__reconciliation.sql"), (CONTROL, "V10_1__a_fix.sql"))}

        self.assertEqual(self.check(head, base), [])

    def test_each_directory_has_versions_of_its_own(self):
        base = {**self.BASE, **files((VIEWS, "V1__the_reader_of_the_views.sql"))}

        self.assertEqual(self.check({**base, **files((VIEWS, "V2__lineage.sql"))}, base), [])

    def test_the_migrations_of_a_directory_that_the_base_does_not_have_hold_at_any_version(self):
        self.assertEqual(self.check({**self.BASE, **files((VIEWS, "V1__the_reader.sql"))}), [])

    def test_a_new_file_that_flyway_would_leave_out_does_not_hold(self):
        for name in ("V3_backfill.sql", "v3__backfill.sql", "V3__backfill.txt", "backfill.sql"):
            with self.subTest(name=name):
                problems = self.check({**self.BASE, **files((CONTROL, name))})

                self.assertEqual(len(problems), 1)
                self.assertIn(f"{name}: not named as a migration that Flyway applies", problems[0])


class RepositoryTest(unittest.TestCase):
    """The script on a repository of git, as CI runs it on the commit that merges a pull request."""

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        self.git("init", "--quiet", "--initial-branch=main")
        self.write(f"{CONTROL}/V1__control_schema.sql", "CREATE TABLE run (id bigint);\n")
        self.write(f"{VIEWS}/V1__the_reader.sql", "-- The reader of the views.\n")
        # A migration of the tests, which no database that is kept has applied.
        self.write("modules/engine/src/test/resources/db/migration/control/V1__x.sql", "SELECT 1;\n")
        self.commit("the base")

    def tearDown(self):
        self.directory.cleanup()

    def git(self, *arguments):
        environment = {
            "PATH": os.environ["PATH"],
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_AUTHOR_NAME": "a",
            "GIT_AUTHOR_EMAIL": "a@example.invalid",
            "GIT_COMMITTER_NAME": "a",
            "GIT_COMMITTER_EMAIL": "a@example.invalid",
        }
        return subprocess.run(
            ["git", "-C", str(self.root), *arguments],
            env=environment,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    def write(self, path, text):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")

    def commit(self, message):
        self.git("add", "--all")
        self.git("commit", "--quiet", "--no-gpg-sign", "--message", message)

    def merged(self, change):
        """A branch that makes a change, merged into main after main moved on, as GitHub does."""
        self.git("switch", "--quiet", "--create", "branch")
        change()
        self.commit("the change")
        self.git("switch", "--quiet", "main")
        self.write("README.md", "main moved on\n")
        self.commit("main moves on")
        self.git("merge", "--quiet", "--no-ff", "--no-gpg-sign", "--message", "merge", "branch")

    def check(self, *revisions):
        """What the script ends in; what it said is kept in self.said."""
        said = io.StringIO()
        with contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
            ended = migrations.run(self.root, list(revisions))
        self.said = said.getvalue()
        return ended

    def test_a_pull_request_that_adds_a_migration_holds(self):
        self.merged(lambda: self.write(f"{CONTROL}/V2__backfill.sql", "CREATE TABLE b (id bigint);\n"))

        self.assertEqual(self.check("HEAD^1", "HEAD"), 0)
        self.assertEqual(self.said, "2 migrations of the base as they were, 1 new, in 2 directories.\n")

    def test_a_pull_request_that_changes_a_comment_of_a_migration_does_not_hold(self):
        self.merged(lambda: self.write(f"{VIEWS}/V1__the_reader.sql", "-- The one reader.\n"))

        self.assertEqual(self.check("HEAD^1", "HEAD"), 1)
        self.assertIn(f"error: {VIEWS}/V1__the_reader.sql: changed since the base", self.said)

    def test_the_migrations_of_the_tests_are_not_held(self):
        self.merged(
            lambda: self.write("modules/engine/src/test/resources/db/migration/control/V1__x.sql", "")
        )

        self.assertEqual(self.check("HEAD^1"), 0)

    def test_a_revision_that_is_not_there_ends_in_2(self):
        for revision in ("HEAD~5", "--help", "no-such-branch"):
            with self.subTest(revision=revision):
                self.assertEqual(self.check(revision, "HEAD"), 2)
                self.assertEqual(self.said, f"error: {revision} is not a commit of this repository\n")

    def test_it_is_given_one_or_two_revisions(self):
        self.assertEqual(self.check(), 2)
        self.assertEqual(self.check("HEAD", "HEAD", "HEAD"), 2)


if __name__ == "__main__":
    unittest.main()
