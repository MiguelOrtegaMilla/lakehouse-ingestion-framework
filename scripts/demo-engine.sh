#!/usr/bin/env bash
# Runs the demo of several processes of the engine, whole (discovery §17, P11.9; `sbt demoEngine`):
# two sources of files that write one table of Bronze and one of Silver between them, and a
# compactor, each the command line in processes of its own, again and again while deliveries keep
# coming, until the demo has shown every way in which they meet, or until its time is up. Then
# it is held to its verifier, the ledger of each source and what the generator says.
#
# Each run keeps its report, what each process wrote, a line for each process and for each run,
# and the commits of both tables in target/demo/<run>/. Its verdict is the third line of the
# report, under its title: correct, incorrect, or inconclusive (nothing wrong, but not all
# shown in its time).
#
# Needs Docker (PostgreSQL with Testcontainers) and about 4 GB of free memory: the test JVM and
# three processes of the engine at one time, 512 MB of heap each. DEMO_MINUTES sets its time (30)
# and DEMO_SEED the seed of its deliveries (a new one each run, said in the report); what the
# processes do at one time is not of the seed.
# Extra arguments go to sbt before the alias, e.g. -J-Xmx2g.
#
# Exits as sbt does: 0 for a demo that is correct or inconclusive, which the report tells apart,
# and 1 for one that is incorrect or did not end.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

# Reports newer than this marker were written by this invocation.
marker="$(mktemp)"
trap 'rm -f "$marker"' EXIT

status=0
sbt -batch "$@" demoEngine || status=$?

echo
echo "Reports written by this run:"
find target/demo -name report.md -newer "$marker" 2>/dev/null | sort | while read -r report; do
  echo "  $report"
  sed -n '3p' "$report" | sed 's/^/    /'
done
exit "$status"
