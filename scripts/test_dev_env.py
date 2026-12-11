"""Tests of dev-env.sh: python3 -m unittest discover -s scripts"""

import os
import shutil
import subprocess
import tempfile
import unittest

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dev-env.sh")

ROLES = [
    "ingest_migrator",
    "ingest_control",
    "ingest_coordination",
    "ingest_maintenance",
    "ingest_reader",
    "sales_owner",
    "sales_ro",
]

EXPORTED = [role.upper() + "_PASSWORD" for role in ROLES] + ["INGEST_HMAC_KEY"]


class DevEnvTest(unittest.TestCase):
    """The script as a checkout has it: in scripts/, beside docker/secrets/ as dev-secrets.sh
    leaves it, here in a directory of the test's own."""

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = work.name
        os.makedirs(os.path.join(self.root, "scripts"))
        self.script = os.path.join(self.root, "scripts", "dev-env.sh")
        shutil.copy(SCRIPT, self.script)
        self.secrets = os.path.join(self.root, "docker", "secrets")
        os.makedirs(self.secrets)
        self.values = {}
        for role in ROLES:
            self.write(role + "_password", "pw-of-" + role)
            self.values[role.upper() + "_PASSWORD"] = "pw-of-" + role
        self.write("hmac_key", "a-key-of-the-masks")
        self.values["INGEST_HMAC_KEY"] = "a-key-of-the-masks"
        self.write("pg_superuser_password", "pw-of-the-superuser")

    def write(self, name, value):
        with open(os.path.join(self.secrets, name), "w") as file:
            file.write(value)

    def bash(self, commands, cwd=None):
        """A bash shell that runs `commands`, with nothing of this environment but PATH."""
        return subprocess.run(
            ["bash", "-c", commands, "bash", self.script],
            env={"PATH": os.environ["PATH"]},
            cwd=cwd or self.root,
            capture_output=True,
            text=True,
            timeout=60,
        )

    def exported(self, output):
        """The variables of the environment that a shell printed with `env -0`."""
        pairs = (line.split("=", 1) for line in output.split("\0") if "=" in line)
        return {name: value for name, value in pairs}

    def test_sourced_it_exports_every_secret_and_says_which_without_a_value(self):
        ran = self.bash('source "$1" && env -0')

        self.assertEqual(ran.returncode, 0, ran.stderr)
        environment = self.exported(ran.stdout)
        for name in EXPORTED:
            self.assertEqual(environment.get(name), self.values[name], name)
        # Not the password of the superuser, nor the one that every psql of the shell would use.
        self.assertNotIn("pw-of-the-superuser", environment.values())
        self.assertNotIn("PGPASSWORD", environment)
        self.assertEqual(
            ran.stderr.strip(), f"exported {' '.join(EXPORTED)}, from {self.secrets}"
        )
        for value in self.values.values():
            self.assertNotIn(value, ran.stderr)

    def test_it_finds_its_secrets_from_any_directory(self):
        elsewhere = tempfile.TemporaryDirectory()
        self.addCleanup(elsewhere.cleanup)

        ran = self.bash('source "$1" && printf %s "$INGEST_CONTROL_PASSWORD"', elsewhere.name)

        self.assertEqual(ran.returncode, 0, ran.stderr)
        self.assertEqual(ran.stdout, "pw-of-ingest_control")

    def test_it_leaves_the_shell_as_it_was_but_for_what_it_exports(self):
        ran = self.bash(
            'before="$-"; source "$1"; status=$?; '
            'printf "%s|%s|%s|" "$status" "$before" "$-"; '
            "declare -F | grep -c lakehouse; "
            "declare -p | grep -c -E '^declare -[^ ]* (dir|roles|missing|exported)=' || true"
        )

        status, before, after, functions = ran.stdout.split("|")
        self.assertEqual(status, "0", ran.stderr)
        self.assertEqual(before, after)
        self.assertEqual(functions.split(), ["0", "0"])

    def test_with_a_secret_missing_it_exports_none_and_says_what_to_run(self):
        os.remove(os.path.join(self.secrets, "ingest_maintenance_password"))
        self.write("hmac_key", "")

        ran = self.bash('source "$1"; status=$?; env -0; printf "\\0status=%s" "$status"')

        environment = self.exported(ran.stdout)
        self.assertEqual(environment["status"], "1")
        for name in EXPORTED:
            self.assertNotIn(name, environment)
        self.assertIn("exported nothing: ingest_maintenance_password hmac_key", ran.stderr)
        self.assertIn("Run scripts/dev-secrets.sh first", ran.stderr)

    def test_run_as_a_command_it_says_to_source_it_and_exports_nothing(self):
        ran = subprocess.run(
            ["bash", self.script],
            env={"PATH": os.environ["PATH"]},
            capture_output=True,
            text=True,
            timeout=60,
        )

        self.assertEqual(ran.returncode, 64)
        self.assertEqual(ran.stdout, "")
        self.assertIn("run 'source scripts/dev-env.sh'", ran.stderr)
        for value in self.values.values():
            self.assertNotIn(value, ran.stderr)


if __name__ == "__main__":
    unittest.main()
