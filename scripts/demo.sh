#!/usr/bin/env bash
# Runs the demo of the two example sources whole, and holds it to what it is to show
# (docs/demo.md): a table of a database loaded incrementally into Bronze and into Silver, changed
# and loaded again, its deletes reconciled, a stretch of its history read again beside it, its
# tables compacted and vacuumed, a file with records that cannot be parsed, and the rows of some
# keys erased. Each command is the command line of the application, in a process of its own, and
# the script stops at the first one that does not end in the code that it is to end in, or does
# not say what it is to say. At the end the tables of the lake are compared with the table of
# the source, row by row.
#
# It makes everything that it uses, anew each time, and touches nothing else: a PostgreSQL of
# its own (the compose project `lakehouse-demo`, on the port DEMO_PG_PORT, 5433 unless said),
# and a directory, DEMO_DIR (target/demo/sales unless said), with its configuration, its lake,
# its landing zone, what every command wrote (out/) and its report (report.txt). The table of
# the source goes back 165 days from the day it is run, and the source reads it four weeks a
# batch: six batches, whichever day that is.
#
# Needs bash, Docker with compose, a JDK 17 and sbt; about 4 GB of free memory. The first run
# downloads what the build needs. About ten minutes after that.
#
#   scripts/demo.sh           runs it; ends in 0 if everything held, in 1 if something did not
#   scripts/demo.sh --clean   removes its database and its directory
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

dir="${DEMO_DIR:-$root/target/demo/sales}"
port="${DEMO_PG_PORT:-5433}"
limit="${DEMO_COMMAND_SECONDS:-600}"
compose=(docker compose -p lakehouse-demo -f docker/docker-compose.yml)
export PG_HOST_PORT="$port"

# The directory is removed whole, so it is one that this script made, or an empty one: one that
# has anything else in it is left as it is, and the script says so.
marker=".made-by-demo.sh"
clean() {
  if [[ -e "$dir" && ! -e "$dir/$marker" && -n "$(ls -A "$dir" 2> /dev/null)" ]]; then
    echo "error: $dir has files and was not made by this script, which would remove it whole: give DEMO_DIR a directory of its own" >&2
    exit 1
  fi
  "${compose[@]}" down -v > /dev/null 2>&1 || true
  rm -rf "$dir"
}

case "${1:-}" in
  "") ;;
  --clean)
    clean
    echo "The demo's database and $dir are removed."
    exit 0
    ;;
  *)
    echo "usage: scripts/demo.sh [--clean]" >&2
    exit 64
    ;;
esac

for needed in docker java sbt; do
  command -v "$needed" > /dev/null || { echo "error: $needed is not on the PATH (docs/setup/dev-environment.md)" >&2; exit 1; }
done

clean
mkdir -p "$dir/out" "$dir/conf/app" "$dir/conf/sources" "$dir/lake" "$dir/landing/sales/returns"
: > "$dir/$marker"
exec > >(tee "$dir/report.txt") 2>&1

step=0
checks=0
last=""
started=$SECONDS

fail() {
  printf '\nFAILED at step %d: %s\n' "$step" "$1"
  printf 'What every command wrote is in %s; the database is left up, and scripts/demo.sh --clean removes it.\n' "${dir#"$root"/}/out"
  exit 1
}

title() {
  step=$((step + 1))
  printf '\n== %d. %s\n' "$step" "$1"
}

# run <exit code expected> <name> <command…>: the command in a process of its own, with what it
# said shown, and both of its outputs kept. What a command says is its standard output and, of
# its error output, where its log goes, the line in which it says why it failed. SHOW=no keeps
# what it said out of the report.
run() {
  local expected="$1" name="$2" code=0
  shift 2
  local out
  out="$dir/out/$(printf '%02d' "$step")-$name"
  local word shown=""
  for word in "${@/#$root\//}"; do
    if [[ "$word" == *" "* ]]; then shown+=" '$word'"; else shown+=" $word"; fi
  done
  printf '$%s\n' "$shown"
  timeout -k 15 "$limit" "$@" > "$out.out" 2> "$out.err" || code=$?
  {
    cat "$out.out"
    grep '^error: ' "$out.err" || true
  } > "$out.said"
  # The directory of the repository is of the machine, and not of the report.
  if [[ "${SHOW:-yes}" == yes ]]; then
    sed -e "s|file://$root/|file:///…/|g" -e "s|$root/||g" -e 's/^/  /' "$out.said"
  fi
  last="$out.said"
  if ((code != expected)); then
    tail -n 5 "$out.err" | cut -c1-600 | sed 's/^/  | /'
    fail "the command ended in $code, and was to end in $expected (${out#"$root"/}.err)"
  fi
  checks=$((checks + 1))
}

# says <what, in words> <extended regular expression>: the last command said it.
says() {
  grep -Eq -- "$2" "$last" || fail "the command did not say that $1"
  printf '  ✓ %s\n' "$1"
  checks=$((checks + 1))
}

# sql <role> <database> <statement>: as psql prints it; value <…>: its one value, bare.
sql() { "${compose[@]}" exec -T postgres psql -X -q -v ON_ERROR_STOP=1 -U "$1" -d "$2" -P pager=off -c "$3"; }
value() { "${compose[@]}" exec -T postgres psql -X -q -v ON_ERROR_STOP=1 -U "$1" -d "$2" -At -c "$3"; }
views() { sql ingest_reader ingestion_control "$1" | sed 's/^/  /'; }

# holds <what, in words> <statement of the views that gives t or f>
holds() {
  [[ "$(value ingest_reader ingestion_control "$2")" == t ]] || fail "the views do not say that $1"
  printf '  ✓ %s\n' "$1"
  checks=$((checks + 1))
}

iso() { date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ; }

ingest="$root/target/demo/bin/ingest"
orders="$root/target/demo/bin/sales-orders"
conf=(--profile "$dir/conf/app/demo.yaml" --sources "$dir/conf/sources")
sales=(--url "jdbc:postgresql://localhost:$port/sales")

# ---------------------------------------------------------------------------------------------
title "The build, the services and the configuration"

echo '$ sbt demoLaunchers   # compiles, and writes target/demo/bin/ingest and sales-orders'
sbt -batch -error demoLaunchers > "$dir/out/00-build.out" 2>&1 ||
  { tail -n 20 "$dir/out/00-build.out"; fail "the build failed"; }

scripts/dev-secrets.sh > /dev/null
# shellcheck source=scripts/dev-env.sh
source scripts/dev-env.sh 2> /dev/null
echo "\$ docker compose -p lakehouse-demo up   # PostgreSQL on port $port: control plane, coordination and the database sales"
"${compose[@]}" up -d --wait > "$dir/out/00-compose.out" 2>&1 ||
  { tail -n 20 "$dir/out/00-compose.out"; fail "PostgreSQL did not start; is the port $port taken? (DEMO_PG_PORT)"; }

# The source goes back 165 days, from a midnight: five batches of four weeks and a sixth, with
# two days to spare before there would be a seventh.
from_s=$(date -u -d "$(date -u -d '165 days ago' +%Y-%m-%d)" +%s)
from="$(iso "$from_s")"

sed -e "s|file:///home/CHANGE_ME/lakehouse-data/lake|file://$dir/lake|" \
  -e "s|file:///home/CHANGE_ME/lakehouse-data/landing|file://$dir/landing|" \
  -e "s|localhost:5432|localhost:$port|" conf/app/local.example.yaml > "$dir/conf/app/demo.yaml"
for source in conf/sources/*.yaml; do
  sed -e "s|localhost:5432|localhost:$port|" \
    -e "s|start: \"2026-01-01T00:00:00Z\"|start: \"$from\"|" "$source" > "$dir/conf/sources/$(basename "$source")"
done
grep -q "start: \"$from\"" "$dir/conf/sources/sales.orders.yaml" ||
  fail "conf/sources/sales.orders.yaml no longer says its start as this script looks for it"

run 0 migrate "$ingest" migrate --profile "$dir/conf/app/demo.yaml" --password env:INGEST_MIGRATOR_PASSWORD
says "the three schemas are migrated" "^observability: version [0-9]+"
run 0 validate "$ingest" validate "${conf[@]}"
says "the configuration is valid, with its two sources" "is valid: .* and 2 sources"

# ---------------------------------------------------------------------------------------------
title "A file is left in the landing zone, with records that cannot be parsed"

returns="$dir/landing/sales/returns/returns-1.csv"
printf 'id,amount\n1,10\n2,20\n3,30,extra\n4\n5,50\n' > "$returns"
echo "  returns-1.csv: five records, one with a value too many and one with a value too few."
echo "  A file is taken once it is a minute old: it is read further down."

# ---------------------------------------------------------------------------------------------
title "A table of a database, loaded incrementally into Bronze: four weeks a batch"

run 0 create "$orders" --create --from "$from" "${sales[@]}"
run 0 run-bronze "$ingest" run "${conf[@]}" --source sales.orders
says "the invocation committed six batches, a run each" "made 6 runs and committed 6 batches"
run 0 run-bronze-again "$ingest" run "${conf[@]}" --source sales.orders
# A batch with no rows is a commit all the same: it adds no file, and says the state of its
# sequence, which is how far the source was read (ADR-0037).
says "run again at once, its batch is the time since then: no rows, and a commit that says how far it read" \
  "0 rows read, 0 written, 0 rejected, into bronze/sales/orders at version [0-9]+"

# ---------------------------------------------------------------------------------------------
title "Silver: one row for each key, typed and masked"

run 0 run-silver "$ingest" run "${conf[@]}" --source sales.orders --layer silver
says "the first batch of Silver is made of all that Bronze has" "silver#1: [0-9]+ rows read, [0-9]+ written, 0 rejected"

# ---------------------------------------------------------------------------------------------
title "The file, now a minute old: its batch fails for the data, and what was set apart is read"

while (($(date +%s) - $(stat -c %Y "$returns") < 62)); do sleep 2; done
run 5 run-returns "$ingest" run "${conf[@]}" --source sales.returns
says "it ends in 5, the code of data that is not right, and says why: 2 of 5 records are more than the source allows" \
  "failed \(data\): 2 of the 5 records of sales.returns/bronze#1 were set apart"
SHOW=no run 0 quarantine "$ingest" quarantine "${conf[@]}" --source sales.returns --records 20
[[ "$(grep -c . "$last")" == 2 ]] || fail "quarantine did not give the two records that were set apart"
printf '  ✓ %s\n' "quarantine gives the two records, whole, a line of JSON each (kept in out/, and not shown)"
checks=$((checks + 1))

# ---------------------------------------------------------------------------------------------
title "The source changes: rows inserted, updated and deleted"

run 0 changes "$orders" --changes "${sales[@]}"
upper="$(sed -n 's/.* and up to \([0-9TZ:.-]*\):.*/\1/p' "$last")"
[[ -n "$upper" ]] || fail "the changes did not say up to when they are"
echo "  Waiting for the clock of the database to be a minute past $upper, the margin of the source."
until [[ "$(value sales_owner sales "SELECT now() > '$upper'::timestamptz + interval '61 seconds'")" == t ]]; do sleep 2; done

run 0 run-bronze "$ingest" run "${conf[@]}" --source sales.orders
says "the next batch reads only what changed" "bronze#[0-9]+: [1-9][0-9]* rows read"
run 0 run-silver "$ingest" run "${conf[@]}" --source sales.orders --layer silver
says "Silver merges that range of versions of Bronze" "silver#2: [1-9][0-9]* rows read"
run 0 reconcile "$ingest" reconcile-deletes "${conf[@]}" --source sales.orders
says "the keys that the source no longer has are marked deleted" "reconciled the deletes"

# ---------------------------------------------------------------------------------------------
title "Two weeks of history read again, beside the regular load: Silver writes nothing"

bf_from="$(iso $((from_s + 28 * 86400)))"
bf_to="$(iso $((from_s + 42 * 86400)))"
run 0 backfill "$ingest" backfill "${conf[@]}" --source sales.orders --backfill weeks-5-and-6 \
  --from "$bf_from" --to "$bf_to" --chunk 7d --reason "two weeks read again, to show a backfill"
says "the backfill committed its two chunks, as a sequence of its own" "committed the chunk 2 of the backfill"
says "and is complete" "^The backfill weeks-5-and-6 of sales.orders is complete"
run 0 run-silver "$ingest" run "${conf[@]}" --source sales.orders --layer silver
# Rows were read, and not none: "0 rows read, 0 written" would say nothing of what Silver skips.
says "every image that was read again has the values of its row: 0 written" \
  "[^0-9][1-9][0-9]* rows read, 0 written, 0 rejected"

# ---------------------------------------------------------------------------------------------
title "The tables compacted and vacuumed, beside the runs"

run 0 compact-bronze "$ingest" compact "${conf[@]}" --source sales.orders
run 0 compact-silver "$ingest" compact "${conf[@]}" --source sales.orders --layer silver
run 0 vacuum-bronze "$ingest" vacuum "${conf[@]}" --source sales.orders --layer bronze
says "the vacuum deletes no file that its table still keeps, and collects what its log no longer needs" \
  "found nothing to delete in bronze/sales/orders.* Its log has a checkpoint of version"
says "and, before anything else, it saves in the table the state of each sequence that writes it" \
  "The state of sales.orders/bronze under its batch #[0-9]+ was saved in the table"
run 0 save-state "$ingest" save-state "${conf[@]}" --source sales.orders
says "the state of every sequence of the source is saved in its table: that of Silver, now" \
  "The state of sales.orders/silver under its batch #[0-9]+ was saved in the table"
run 0 save-state-due "$ingest" save-state "${conf[@]}" --due
says "what is started every day finds nothing due, and opens no table" \
  "^No sequence of the control plane is due"

# ---------------------------------------------------------------------------------------------
title "The lake against the source, row by row"

run 0 verify "$orders" --verify --lake "$dir/lake" "${sales[@]}"
says "Silver and Bronze hold to the table of the source" "^The lake holds to the source"

# ---------------------------------------------------------------------------------------------
title "Three keys are erased: from the source first, then from Silver and Bronze by a command"

keys="$dir/keys.csv"
# One statement deletes the three rows from the source and gives their keys, which go from it
# to the file: a key is in no command line, that of psql neither.
(umask 077 && {
  echo order_id
  value sales_owner sales "DELETE FROM public.orders WHERE order_id IN
    (SELECT order_id FROM public.orders ORDER BY order_id LIMIT 3) RETURNING order_id"
} > "$keys")
[[ "$(wc -l < "$keys")" -eq 4 ]] || fail "the source did not give the three keys that it deleted"
echo "  keys.csv: a first line that names the key, and three keys. A key is in no command line, output or log."
run 0 erase-dry-run "$ingest" erase "${conf[@]}" --source sales.orders --keys-file "$keys" --dry-run
says "the dry run says what it would delete, and deletes nothing" "would delete now: 3 rows from silver/sales/orders"
run 0 erase "$ingest" erase "${conf[@]}" --source sales.orders --keys-file "$keys" --reason "demo request 1"
says "the rows are deleted from both tables, and it says until when their files have them" "erased 3 keys of sales.orders"
run 0 erase-again "$ingest" erase "${conf[@]}" --source sales.orders --keys-file "$keys" --dry-run
says "asked again, there is nothing left of them" "would delete now: 0 rows from silver/sales/orders, 0 rows from bronze/sales/orders"
run 0 verify-erased "$orders" --verify --lake "$dir/lake" --erased "$keys" "${sales[@]}"
says "no table has a row of an erased key, and the rest still holds" "^The lake holds to the source"

# ---------------------------------------------------------------------------------------------
title "What happened, read from the views"

echo "  Every run of the table, by kind and sequence:"
views "SELECT run_kind, txn_app_id AS sequence, status, count(*) AS runs,
              sum(rows_read) AS rows_read, sum(rows_written) AS rows_written
         FROM observability.runs WHERE source_id = 'sales.orders' GROUP BY 1, 2, 3 ORDER BY 2, 1"
echo "  Each batch of Silver: what it was given, and what it did not write."
views "SELECT batch_seq, rows_read, rows_written, rows_not_applied, rows_late, rows_unchanged
         FROM observability.runs
        WHERE source_id = 'sales.orders' AND layer = 'silver' AND run_kind = 'regular' ORDER BY batch_seq"
echo "  The erasure: who asked, how many rows, until when the files and the log have them, and never a key."
views "SELECT table_path, status, reason, keys, rows_deleted, files_kept_until::date, log_kept_until::date
         FROM observability.deletions ORDER BY table_path"

holds "no run of sales.orders ended otherwise than well" \
  "SELECT count(*) = 0 FROM observability.runs WHERE source_id = 'sales.orders' AND status <> 'SUCCEEDED'"
holds "the one run that failed is that of the file, for its data" \
  "SELECT count(*) = 1 FROM observability.runs WHERE source_id = 'sales.returns' AND status = 'FAILED'"
holds "both layers are at their last batch, and Silver has read all of Bronze" \
  "SELECT count(*) = 2 AND bool_and(last_run_status = 'SUCCEEDED') AND max(bronze_versions_behind) = 0
     FROM observability.freshness WHERE source_id = 'sales.orders'"
holds "no source is kept out by a compaction" "SELECT count(*) = 0 FROM observability.paused_sources"

printf '\nThe demo held: %d checks in %d steps, in %d s.\n' "$checks" "$step" "$((SECONDS - started))"
cat << EOF
Its report is ${dir#"$root"/}/report.txt, and what each command wrote, its log among it, ${dir#"$root"/}/out/.
The database is left up, to look at:
  docker compose -p lakehouse-demo -f docker/docker-compose.yml exec postgres psql -U ingest_reader -d ingestion_control
scripts/demo.sh --clean removes it, and the directory.
EOF
