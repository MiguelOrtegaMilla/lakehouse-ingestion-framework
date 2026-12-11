# Exports into the shell that sources it the local development secrets that the commands read by
# their `env:` references: the password of each role of the application and of the demo source,
# and the key that Silver masks with, as scripts/dev-secrets.sh made them in docker/secrets/.
# A shell that runs a command of the framework sources it once:
#
#   source scripts/dev-env.sh
#
# It is for bash. Run as a command, it would export into a shell that ends with it: it says so,
# and ends in 64. It exports all of them or none, never writes a value, and sets no option of
# the shell that sources it: what it defines to do its work it takes away again.
#
# Not exported: the password of the superuser of PostgreSQL, which no command of the framework
# uses, and PGPASSWORD, which every psql of the shell would then use: a reader of the views gives
# psql INGEST_READER_PASSWORD itself.

if [ -z "${BASH_VERSION:-}" ]; then
  echo "scripts/dev-env.sh is for bash: source it from a bash shell" >&2
  return 1 2>/dev/null || exit 64
fi

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  echo "scripts/dev-env.sh exports into the shell that sources it, and this one ends with it:" \
    "run 'source scripts/dev-env.sh'" >&2
  exit 64
fi

__lakehouse_dev_env() {
  local dir name file missing=() exported=()
  local roles=(
    ingest_migrator ingest_control ingest_coordination ingest_maintenance ingest_reader
    sales_owner sales_ro
  )
  dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/docker/secrets"

  for name in "${roles[@]}"; do
    [[ -s "$dir/${name}_password" ]] || missing+=("${name}_password")
  done
  [[ -s "$dir/hmac_key" ]] || missing+=("hmac_key")
  if ((${#missing[@]} > 0)); then
    echo "scripts/dev-env.sh exported nothing: ${missing[*]} not in $dir." \
      "Run scripts/dev-secrets.sh first" >&2
    return 1
  fi

  for name in "${roles[@]}"; do
    file="$dir/${name}_password"
    export "${name^^}_PASSWORD=$(<"$file")"
    exported+=("${name^^}_PASSWORD")
  done
  export INGEST_HMAC_KEY="$(<"$dir/hmac_key")"
  exported+=("INGEST_HMAC_KEY")
  echo "exported ${exported[*]}, from $dir" >&2
}

if __lakehouse_dev_env; then
  unset -f __lakehouse_dev_env
else
  unset -f __lakehouse_dev_env
  return 1
fi
