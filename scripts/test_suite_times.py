"""Tests of suite_times.py: python3 -m unittest discover -s scripts"""

import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

import suite_times


def report(directory, name, seconds, tests=1, root="testsuite"):
    """A report of one suite, as sbt writes it, or inside a list of suites."""
    suite = f'<testsuite name="{name}" tests="{tests}" time="{seconds}"><testcase name="t"/></testsuite>'
    text = suite if root == "testsuite" else f"<testsuites>{suite}</testsuites>"
    with open(os.path.join(directory, f"TEST-{name}.xml"), "w", encoding="utf-8") as out:
        out.write("<?xml version='1.0' encoding='UTF-8'?>\n" + text)


def failing(directory, name, tests):
    """A report of a suite whose tests failed or were aborted: (test, kind, why) of each."""
    cases = "".join(
        f'<testcase name="{test}"><{kind} message="{why}">a stack</{kind}></testcase>'
        for test, kind, why in tests
    )
    suite = f'<testsuite name="{name}" tests="{len(tests) + 1}" time="1"><testcase name="fine"/>{cases}</testsuite>'
    with open(os.path.join(directory, f"TEST-{name}.xml"), "w", encoding="utf-8") as out:
        out.write("<?xml version='1.0' encoding='UTF-8'?>\n" + suite)


class SuiteTimesTest(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.one = os.path.join(self.work.name, "one")
        self.two = os.path.join(self.work.name, "two")
        os.makedirs(self.one)
        os.makedirs(self.two)

    def run_main(self, *directories, summary=None, budget=None, started_at=None, now=None):
        env = {"GITHUB_STEP_SUMMARY": summary} if summary else {}
        if started_at is not None:
            env["SUITES_STARTED_AT"] = started_at
        out = io.StringIO()
        clock = mock.patch.object(suite_times.time, "time", return_value=now) if now else mock.MagicMock()
        with mock.patch.dict(os.environ, env, clear=True), redirect_stdout(out), clock:
            code = suite_times.main(list(directories), budget)
        return code, out.getvalue()

    def refused(self, *given):
        """The exit code of a command line that is not one, with what it says left unprinted."""
        with self.assertRaises(SystemExit) as exit_, redirect_stderr(io.StringIO()):
            suite_times.arguments(list(given))
        return exit_.exception.code

    def test_the_suites_of_every_directory_the_longest_first(self):
        report(self.one, "a.FastSpec", 1.5, tests=3)
        report(self.two, "b.SlowSpec", 120.25, tests=40)
        report(self.two, "c.MiddleSpec", 30, root="testsuites")
        self.assertEqual(
            suite_times.suites([self.one, self.two]),
            [(120.25, "b.SlowSpec", 40), (30.0, "c.MiddleSpec", 1), (1.5, "a.FastSpec", 3)],
        )

    def test_a_line_for_each_suite_and_one_notice_with_them_all(self):
        report(self.one, "a.FastSpec", 1.5)
        report(self.one, "b.SlowSpec", 120.25)
        code, out = self.run_main(self.one)
        self.assertEqual(code, 0)
        printed = out.splitlines()
        self.assertEqual(printed[0], "   120.2 s  b.SlowSpec (1)")
        self.assertEqual(printed[2], "   121.8 s  2 suites")
        # One command of the workflow: one line, its ends of lines escaped, the total first.
        notice = printed[3]
        self.assertTrue(notice.startswith("::notice title=Time of each suite::2 suites, 121.8 s%0A"))
        self.assertIn("  120.2 s  SlowSpec%0A", notice)
        self.assertEqual(len(printed), 4)

    def test_a_notice_keeps_within_what_github_keeps_and_says_what_it_left_out(self):
        found = [(float(100 - i), f"lakehouse.ingestion.it.part.Suite{i:03d}Spec", 1) for i in range(400)]
        message = suite_times.notice(found)
        self.assertLessEqual(len(message), suite_times.NOTICE_LIMIT)
        lines = message.splitlines()
        self.assertEqual(lines[0], f"400 suites, {sum(s for s, _, _ in found):.1f} s")
        self.assertEqual(lines[1], "  100.0 s  Suite000Spec")
        left_out = 400 - (len(lines) - 2)
        self.assertTrue(lines[-1].startswith(f"and {left_out} more, "))
        self.assertGreater(left_out, 0)

    def test_a_notice_of_suites_that_fit_leaves_none_out(self):
        found = [(2.0, "a.BSpec", 1), (1.0, "c.DSpec", 1)]
        self.assertEqual(suite_times.notice(found), "2 suites, 3.0 s\n    2.0 s  BSpec\n    1.0 s  DSpec")

    def test_a_percent_in_a_name_is_escaped_in_the_notice(self):
        report(self.one, "a%Spec", 1)
        _, out = self.run_main(self.one)
        self.assertIn("a%25Spec", out.splitlines()[-1])

    def test_the_summary_of_the_job_has_a_table(self):
        report(self.one, "a.FastSpec", 1.5, tests=3)
        summary = os.path.join(self.work.name, "summary.md")
        self.run_main(self.one, summary=summary)
        with open(summary, encoding="utf-8") as written:
            text = written.read()
        self.assertIn("| Suite | Tests | Seconds |", text)
        self.assertIn("| a.FastSpec | 3 | 1.5 |", text)
        self.assertIn("| 1 suites | | 1.5 |", text)

    def test_no_report_is_said_and_is_no_failure(self):
        code, out = self.run_main(self.one, os.path.join(self.work.name, "not-there"))
        self.assertEqual(code, 0)
        self.assertIn("no report of a suite", out)
        self.assertNotIn("::notice", out)

    def test_suites_over_their_budget_are_a_warning_and_no_failure(self):
        report(self.one, "a.FastSpec", 1.5)
        report(self.one, "b.SlowSpec", 120.25)
        code, out = self.run_main(self.one, budget=121.7)
        self.assertEqual(code, 0)
        printed = out.splitlines()
        # After the notice, which is there as without a budget: the times are what it is read by.
        self.assertTrue(printed[3].startswith("::notice title=Time of each suite::2 suites, 121.8 s"))
        self.assertEqual(
            printed[4],
            "::warning title=Suites over their budget::2 suites took 121.8 s, more than the "
            "121.7 s that they have: share the suites between the parts again, by the time of each",
        )
        self.assertEqual(len(printed), 5)

    def test_suites_that_took_their_budget_or_less_are_no_warning(self):
        report(self.one, "a.FastSpec", 1.5)
        report(self.one, "b.SlowSpec", 120.25)
        for budget in (121.75, 1200.0):
            _, out = self.run_main(self.one, budget=budget)
            self.assertNotIn("::warning", out)
            self.assertEqual(len(out.splitlines()), 4)

    def test_the_budget_is_of_the_step_where_it_says_when_it_started(self):
        report(self.one, "a.FastSpec", 1.5)
        report(self.one, "b.SlowSpec", 120.25)
        # Its suites took 121.8 s, and the step that ran them 300 s, with what it costs besides:
        # under a budget of 200 s the suites alone would pass unseen.
        code, out = self.run_main(self.one, budget=200.0, started_at="1765450000", now=1765450300.0)
        self.assertEqual(code, 0)
        printed = out.splitlines()
        self.assertTrue(
            printed[3].startswith(
                "::notice title=Time of each suite::2 suites, 121.8 s, 300.0 s the step that ran them%0A"
            )
        )
        self.assertEqual(
            printed[4],
            "::warning title=Suites over their budget::the step that ran 2 suites took 300.0 s, "
            "121.8 s of them the suites, more than the 200.0 s that it has: share the suites "
            "between the parts again, by the time of each",
        )
        self.assertEqual(len(printed), 5)
        # A step within its budget is no warning, though its suites and the rest are near it.
        _, within = self.run_main(self.one, budget=300.0, started_at="1765450000", now=1765450300.0)
        self.assertNotIn("::warning", within)

    def test_a_step_within_its_budget_is_no_warning_whatever_its_suites_took(self):
        # The budget is of the step, and not of both: suites that a report says took longer than
        # the step did, as those of several modules run at once would, are no warning by it.
        report(self.one, "a.FastSpec", 150.0)
        report(self.one, "b.SlowSpec", 150.0)
        _, out = self.run_main(self.one, budget=200.0, started_at="1765450000", now=1765450180.0)
        self.assertNotIn("::warning", out)

    def test_the_summary_of_the_job_says_the_time_of_the_step(self):
        report(self.one, "a.FastSpec", 1.5, tests=3)
        summary = os.path.join(self.work.name, "summary.md")
        self.run_main(self.one, summary=summary, started_at="1765450000", now=1765450090.5)
        with open(summary, encoding="utf-8") as written:
            text = written.read()
        self.assertIn("| 1 suites | | 1.5 |\n| the step that ran them | | 90.5 |", text)

    def test_a_start_that_is_no_time_leaves_the_budget_to_the_suites(self):
        report(self.one, "a.FastSpec", 1.5)
        report(self.one, "b.SlowSpec", 120.25)
        # Nothing, no number, none over zero, and one that is after now: the step is not timed.
        for started_at in ("", "soon", "0", "-5", "nan", "1765450999"):
            _, out = self.run_main(self.one, budget=121.7, started_at=started_at, now=1765450300.0)
            printed = out.splitlines()
            self.assertTrue(printed[3].startswith("::notice title=Time of each suite::2 suites, 121.8 s%0A"), started_at)
            self.assertTrue(printed[4].startswith("::warning title=Suites over their budget::2 suites took 121.8 s"), started_at)

    def test_no_error_where_no_test_failed(self):
        report(self.one, "a.FastSpec", 1.5)
        _, out = self.run_main(self.one)
        self.assertNotIn("::error", out)

    def test_an_error_for_each_suite_with_a_test_that_failed_or_was_aborted(self):
        report(self.one, "a.FastSpec", 1.5)
        failing(self.one, "b.RedSpec", [("one thing", "failure", "1 was not\n   equal to 2"), ("another", "error", "x" * 400)])
        failing(self.two, "c.OtherSpec", [("a third", "failure", "50% of it")])
        _, out = self.run_main(self.one, self.two)
        errors = [line for line in out.splitlines() if line.startswith("::error")]
        self.assertEqual(
            errors,
            [
                "::error title=Tests that failed::RedSpec: 2 failed%0A- one thing: 1 was not equal to 2%0A- another: " + "x" * 300,
                "::error title=Tests that failed::OtherSpec: 1 failed%0A- a third: 50%25 of it",
            ],
        )

    def test_the_tests_of_a_suite_that_do_not_fit_in_its_error_are_counted(self):
        failing(self.one, "b.RedSpec", [(f"test {n}", "failure", "y" * 300) for n in range(20)])
        (message,) = suite_times.failures(suite_times.failed([self.one]))
        self.assertLessEqual(len(message), suite_times.NOTICE_LIMIT)
        self.assertTrue(message.startswith("RedSpec: 20 failed\n- test 0: yyy"))
        self.assertTrue(message.endswith("\nand 8 more"), message[-40:])

    def test_the_tenth_error_is_of_the_suites_that_are_left(self):
        for n in range(12):
            failing(self.one, f"p.Red{n:02d}Spec", [("it", "failure", "no")] * (n + 1))
        messages = suite_times.failures(suite_times.failed([self.one]))
        self.assertEqual(len(messages), 10)
        self.assertEqual(messages[8], "Red08Spec: 9 failed" + "\n- it: no" * 9)
        self.assertEqual(messages[9], "and 3 more suites: Red09Spec (10), Red10Spec (11), Red11Spec (12)")

    def test_a_budget_and_no_report_is_no_warning(self):
        code, out = self.run_main(self.one, budget=1.0)
        self.assertEqual(code, 0)
        self.assertNotIn("::warning", out)

    def test_the_command_line_has_directories_and_may_have_a_budget(self):
        self.assertEqual(suite_times.arguments(["one", "two"]), (["one", "two"], None))
        self.assertEqual(suite_times.arguments(["--budget", "1200", "one"]), (["one"], 1200.0))
        self.assertEqual(suite_times.arguments(["one", "--budget", "0.5"]), (["one"], 0.5))

    def test_a_command_line_that_is_not_one_ends_in_2(self):
        self.assertEqual(self.refused(), 2)
        self.assertEqual(self.refused("--budget", "1200"), 2)
        self.assertEqual(self.refused("--budget"), 2)
        for budget in ("0", "-5", "many", "nan", "inf"):
            self.assertEqual(self.refused("--budget", budget, "one"), 2, budget)
        # No option by the start of its name, which a typo of another would be taken for.
        self.assertEqual(self.refused("--bud", "1200", "one"), 2)


if __name__ == "__main__":
    unittest.main()
