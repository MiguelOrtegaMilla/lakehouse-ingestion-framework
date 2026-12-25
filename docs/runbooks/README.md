# Runbooks: what an operator does, by symptom

[The guide](../operations/running-a-source.md) says how each command works, command by command. A runbook starts from the other end: an exit code and a message, or a request that arrived, and what to do about it, in order. Each is a page, and each was run once for real before it was written ([below](#how-each-was-run)).

## The runbooks

| Runbook | When |
|---|---|
| [A run died halfway](recover-run.md) | A process of `run` was killed, or went with its machine: 137, 143, 1, and then 2 from the next trigger |
| [A run is refused because the configuration of its source changed](reset-state.md) | `run` ends in 4: `the configuration of … changed in a way that what was ingested of it cannot follow` |
| [The LogStore refuses a table that is tainted](untaint-table.md) | Every run that writes a table ends in 4: `is tainted and refuses writes until an operator verifies and re-adopts it` |
| [A person asks to be forgotten](gdpr-erasure.md) | A request to erase the data of a person, with its reference: the source first, then `erase` by key, then the vacuums, until `observability.deletions` says that the files are gone |
| [The control plane was made anew, or restored from an earlier copy](align-epochs.md) | Every command that takes a lease ends in 4: `the coordination store has the epoch … in force for …, and this run holds its lease under …`; and once that is mended, a source ends in 4: `the table at … has the batches of … up to #…, and the control plane of this run has none of them` |
| [The LogStore refuses a table that its registry does not know, or knows otherwise](adopt-table.md) | Every run that writes a table ends in 4: `is not a coordinated table`, for one that was moved, copied in or restored; `is being written from an earlier version than its registry knows`, for one that was deleted |

## By what the command said

The exit code, and the words of the message that tell one case from another. A message that is none of these is in [the guide](../operations/running-a-source.md), under its command.

| Code | The message has | Runbook |
|---|---|---|
| 137, 143, 1, or no code at all | Nothing of the application: the process was killed, or went with its machine | [A run died halfway](recover-run.md) |
| 2 | `was skipped: the run … holds the lease of the source`, trigger after trigger, with no process of that run alive | [A run died halfway](recover-run.md) |
| 4 | `the configuration of … changed in a way that what was ingested of it cannot follow` | [The configuration of its source changed](reset-state.md) |
| 4 | `is tainted and refuses writes until an operator verifies and re-adopts it` | [A table that is tainted](untaint-table.md) |
| 4 | `is not a coordinated table` | [A table that the registry does not know](adopt-table.md) |
| 4 | `is being written from an earlier version than its registry knows`, or `is committed and acknowledged, and its file is not in the log` | [A table that the registry knows otherwise](adopt-table.md) |
| 4 | `the coordination store has the epoch … in force for …, and this run holds its lease under …` | [The control plane was made anew](align-epochs.md) |
| 4 | `has the batches of … up to #…, and the control plane of this run` | [The control plane was made anew, or restored from an earlier copy](align-epochs.md) |
| None: a request | A person asks for their data to be erased | [A person asks to be forgotten](gdpr-erasure.md) |

A code of 3 is a failure that passes: the orchestrator runs the command again, and no runbook is needed until it does not pass. What each code means is in [discovery §14.1](../architecture/00-architecture-discovery.md#141-exit-codes-the-contract-with-the-orchestrator).

## How one is read

Every runbook has the same parts, in the same order:

| Part | What it has |
|---|---|
| **Symptom** | The exit code and the message as the command gives them, and what the views of `observability` show. If it is not what is in front of you, it is another runbook |
| **Check first** | What to look at before anything is changed, and what each answer means |
| **Do** | The commands, in order, as they are typed |
| **Verify** | What is seen when it is mended, and where |
| **Do not** | What looks like a way out and is not, and what it would break |
| **More** | The section of the guide and the decision record behind it |
| **Run for real** | The date and the commit that it was run at, and the test that holds the message that it quotes |

## Before any of them

- **A command reads its passwords from the environment of its shell.** `source scripts/dev-env.sh` exports those of local development ([the guide](../operations/running-a-source.md#local-services)). A runbook says which role each command runs as: the engine's for a run and for the actions of an operator on a source, `ingest_maintenance` for `maintain-table`, `ingest_reader` for the views.
- **The exit code is the command's.** Under `sbt "cli/run …"`, as the commands are written here, sbt ends in 1 for any code that is not 0 and prints the code of the command in a line of its own, `nonzero exit code returned from runner: <code>` ([discovery §14.1](../architecture/00-architecture-discovery.md#141-exit-codes-the-contract-with-the-orchestrator)). The codes in a runbook are those of that line.
- **What a command did is on its standard output, and its log on its error output**, a JSON object a line ([the guide](../operations/running-a-source.md#where-a-command-logs)). The messages quoted here are of the standard output, or the `message` of the last line of the log.
- **Every action of an operator asks for `--reason`**, and records it with the user of the process. Write what somebody reading the audit trail in a year needs: what was seen, and why this was the answer.
- **The views are read as `ingest_reader`**, which reads them and nothing else:

  ```bash
  PGPASSWORD="$INGEST_READER_PASSWORD" psql -h 127.0.0.1 -U ingest_reader -d ingestion_control
  ```

## How each was run

Against the services of [`docker/docker-compose.yml`](../../docker/docker-compose.yml) under a project name of their own and on a port of their own, with a lake and a landing zone made for it, the example profile and the two sources of [`conf/sources/`](../../conf/sources) pointed at them, and the schemas at the version of the commit that each runbook names. Each command was started as `cli/run` starts it, in a process of its own, so that the code it ended in is the command's. The symptom was made as it comes about: a process killed with `kill -9`, a configuration changed, a commit made without the LogStore, a control plane made anew.

What a runbook quotes is what the command printed then, cut where a line is long, with the ids of that run. A message that a runbook quotes is also held by a test of the suite, named at the end of the runbook: a change of the message turns that test red, and the runbook is then read again.
