# A person asks to be forgotten

A request to erase the data of a person arrived, and rows of that person are in the lake. No command failed: this runbook starts from the request. **Find the keys of the person's rows in each source, have the source erase them first, then the files of its landing zone, then `erase` each source with a reference of the request, and vacuum each table on its schedule. It is done when `observability.deletions` says by which vacuum the files were gone, and not before.**

## Symptom

A request with a reference (`request 2026-118`), and somebody who knows who the person is in the systems that the sources read. The engine is told a person by the key of a source (`keys` in its file), and by nothing else.

What the lake has of a person, and where each part goes:

| Where | How it goes |
|---|---|
| The rows of Silver and of Bronze, and what Silver set apart of them | `erase`, by key |
| The files that those tables had before the erasure, and what their logs say of them | `vacuum` of each table, once the table has kept them for as long as it says: 7 days for its files and 30 for its log, unless the table says otherwise |
| The records that Bronze rejected, which are text that no key tells | `expire-quarantine`, by their age, and `vacuum --quarantine` |
| The source, and the files of its landing zone | Not the engine's: whoever owns them, first |

## Check first

- **Which sources have the person, and by which keys?** `validate` lists every source with its tables, and the file of each source says its `keys`. The keys are found where the person is known: in the system of the source, or in Silver. **Take them before the source erases the person**, which is the next step: after it, the source cannot say which rows were theirs.
- **Has the source erased the person, and its landing zone?** In this order: the source, the files of its landing zone, and then `erase`. A source that still has the rows brings them back with its next load, and a file of the landing zone that has them is taken by the next run, or read again by a `reprocess` ([the guide](../operations/running-a-source.md#deleting-the-rows-of-a-person-erase)). An erasure deletes what the tables have when it comes.
- **Is the source up to date in both layers?** An erasure deletes nothing while a batch of the source is planned, or while its Silver is behind its Bronze: a row of the person could be written after it. Run the source into Bronze and into Silver first, and see that nothing of it is in `observability.runs_in_flight`.
- **Where Silver masks the key** (`mask: hmac`), the command needs the key of the masks in its environment, as a run into Silver does, and is refused with any other.
- **The file of keys is personal data.** It is kept out of the repository and out of the lake, readable by its user alone, and deleted once every source is erased. Nothing of the engine copies it, and no key is said in any output, log, commit or row of the control plane.

## Do

As the role of the engine (`source scripts/dev-env.sh`).

1. **Write the keys in a file**: a first line that names the columns of the key, and a key a line.

   ```text
   order_id
   1
   4
   ```

2. **Ask what it would delete**, which deletes nothing, holds no lease and needs no reason:

   ```bash
   sbt "cli/run erase --profile conf/app/local.yaml --sources conf/sources --source sales.orders --keys-file /secure/keys.csv --dry-run"
   ```

   ```text
   An erasure of 390 keys of sales.orders would delete now: 390 rows from silver/sales/orders, 390 rows from bronze/sales/orders. It holds no lease, and is no run: an erasure deletes what the tables have when it comes, and nothing while a batch of the source is planned or its Silver is behind its Bronze. Nothing was deleted.
   ```

   Rows of Bronze that are not what was expected, more or fewer, are looked at before anything is deleted: Bronze has a row for each change of a key that was ingested, and Silver one for a key.

3. **Erase**, with the reference of the request as its reason, and nothing of the person in it:

   ```bash
   sbt "cli/run erase --profile conf/app/local.yaml --sources conf/sources --source sales.orders --keys-file /secure/keys.csv --reason 'request 2026-118'"
   ```

   ```text
   The run 01a2a497-fe16-… erased 390 keys of sales.orders: 390 rows from silver/sales/orders, in its version 1: they are in the files that the table had until a vacuum of it that comes 7d after this, and the least and greatest values of its key in its log until one that comes 30d after; 390 rows from bronze/sales/orders, in its version 13: they are in the files … The staging of the source was swept (0 files). The records that Bronze rejected of the source are text that was not read as a row, which no key tells: they are deleted once they are 7d old (quarantine.retention), by expire-quarantine --source sales.orders.
   ```

   From that commit on no version of either table has the rows. The files that the tables had still do, and the message says until when.

4. **Where it ends in 3 or in 2, nothing was deleted, and the message says what to run.** Then ask again with the same keys.

   - **3, Silver is behind Bronze**: a batch reached Bronze since the last run into Silver.

     ```text
     error: the sequence of Silver of sales.orders is behind Bronze: it has read bronze/sales/orders up to version 12, the table is at version 18, and 1 row of the source came after. Silver reads them by the files that those versions had, in which a row that is deleted from Bronze still is: it would write it. Run the source into Silver, which brings it up to Bronze (run --source sales.orders --layer silver); then ask for the erasure again, with the same keys. This run deleted nothing
     ```

   - **3, a batch is planned and not committed**: a run died with it ([a run died halfway](recover-run.md)). The message gives the run that finishes the batch and the command that gives it up.
   - **2**: a run of the source, a compaction, a vacuum, an expiry or another erasure holds a lease that it needs. Wait for it, and ask again.
   - **4** is another matter: the file of keys is not one, a key is no value of its column or is not written exactly as one (the message says its line, and how a key is written), the key of the masks is another, or [the configuration of the source changed](reset-state.md). Nothing was deleted either.

5. **Every other source that has the person**, each with the keys that it has. Sources that share a table are erased one by one: the same key under another source is another row.

6. **Vacuum each table, on its schedule.** One that comes while the table still keeps the files deletes none of them, and says so. In Bronze it also says the directory of the change data of the erasure, which Delta counts and cannot delete yet:

   ```bash
   sbt "cli/run vacuum --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer silver"
   sbt "cli/run vacuum --profile conf/app/local.yaml --sources conf/sources --source sales.orders --layer bronze"
   ```

   ```text
   The run 01a2a535-0459-… found nothing to delete in bronze/sales/orders, at file:///…/lake/bronze/sales/orders: it has no file that it has not had for 7d, which is what it keeps one for; its commits are the versions 16 and 17. Its log has a checkpoint of version 17 and the commits from version 0 on, and 18 temporary files of its commits were collected. 1 directory that Delta counted among what it was to delete is still there, _change_data: it holds files that the table has had for less than that, and a vacuum deletes a directory once it finds nothing in it.
   ```

   The files are deleted by the first vacuum of each table that comes after `files_kept_until`, and what the log says of them by the first after `log_kept_until` ([below](#verify)). A table that is vacuumed every day needs nothing more than that.

7. **The records that Bronze rejected** go by their age, a week unless the source says otherwise (`quarantine.retention`), and their files with the vacuum of the quarantine after that:

   ```bash
   sbt "cli/run expire-quarantine --profile conf/app/local.yaml --sources conf/sources --source sales.orders"
   sbt "cli/run vacuum --profile conf/app/local.yaml --sources conf/sources --source sales.orders --quarantine"
   ```

   A source that never rejected a record has no quarantine, and the first says so: `found no table at … and there is nothing to delete`.

## Verify

- **The tables have no row of the keys.** The dry run says none, and so does an erasure that is asked for again:

  ```text
  An erasure of 390 keys of sales.orders would delete now: 0 rows from silver/sales/orders, 0 rows from bronze/sales/orders. …
  ```

- **`observability.deletions` has a row for each table**, with who asked, the reference, how many keys and rows, and never a key:

  ```sql
  SELECT table_path, status, reason, keys, deleted, rows_deleted, delete_version,
         files_kept_until::date, files_vacuumed_by, log_kept_until::date, log_cleaned_by, to_finish
    FROM observability.deletions WHERE reason = 'request 2026-118' ORDER BY table_path;
  ```

  ```text
       table_path      |  status   |      reason      | keys | deleted | rows_deleted | delete_version | files_kept_until | files_vacuumed_by | log_kept_until | log_cleaned_by | to_finish
   bronze/sales/orders | SUCCEEDED | request 2026-118 |  390 | yes     |          390 |             13 | 2026-12-30       |                   | 2027-01-23     |                |
   silver/sales/orders | SUCCEEDED | request 2026-118 |  390 | yes     |          390 |              1 | 2026-12-30       |                   | 2027-01-23     |                |
  ```

- **It is done when `files_vacuumed_by` and `log_cleaned_by` name a run, in every row.** Until `files_vacuumed_by` does, the values of the person are in files of the lake that no version of the table reads; until `log_cleaned_by` does, the least and the greatest key of each of those files are in the log. A vacuum that came before `files_kept_until`, as the one above, fills neither. `to_finish` is empty unless an erasure died halfway, and then it is the command that ends it.
- **What the person is told** is those two dates, and not the day of the `erase`.

## Do not

- **Do not write a name, an address or a key in `--reason`, nor a key on the command line.** The reason is kept with the run for as long as the control plane is, where no erasure reaches it; a command line is in the list of processes of the machine.
- **Do not delete the rows with another tool.** A `DELETE` made without the LogStore [taints the table](untaint-table.md), Silver does not follow it, and nothing records who asked or why.
- **Do not erase before the source has.** The rows come back with its next load, and the erasure is to be asked for again.
- **Do not take the vacuum that follows the erasure for the end of it.** It ends in 0 and deletes nothing: the table keeps its files for a week.
- **Do not `VACUUM` the table by hand with a shorter retention to hurry it.** It is a writer without the LogStore, it goes by no guard, and it deletes the files of a run that is writing. A table that is to forget sooner says so in its properties, which is its owner's to decide, with what it costs ([the guide](../operations/running-a-source.md#deleting-what-a-table-has-no-longer-vacuum)).
- **Do not leave the file of keys behind**, and do not forget what is not the lake: a backup of the lake or of the source, an export, a table that somebody built from Silver. The engine deletes from the tables that it writes.

## More

- The guide: [`erase`](../operations/running-a-source.md#deleting-the-rows-of-a-person-erase), [`vacuum`](../operations/running-a-source.md#deleting-what-a-table-has-no-longer-vacuum), [`expire-quarantine`](../operations/running-a-source.md#deleting-what-a-quarantine-has-kept-long-enough-expire-quarantine) and [the views](../operations/running-a-source.md#lineage-and-observability-the-views).
- [ADR-0035](../adr/0035-the-erasure-of-a-person-and-the-retention-of-a-quarantine.md), the erasure of a person and where its values are until when; [ADR-0034](../adr/0034-the-vacuum-of-the-tables-of-the-engine.md), the vacuum, with the directory that Delta counts and cannot delete (As built, P12.6).
- [The threat model](../security/threat-model.md), for what holds personal data outside the tables.

## Run for real

On 2026-12-23 and 2026-12-24, with `sales.orders` ingested whole into Bronze and Silver (2,298 rows) and the 390 orders of one made-up customer as the keys: the rows deleted at the source; the dry run (0: 390 rows of each table); `erase` (0); the dry run again (0: none of either); the views; the vacuum of Silver (0, nothing to delete) and of Bronze; a row changed at the source and run into Bronze alone, and `erase` again (3, Silver behind Bronze); the run into Silver, and `erase` again (0, no row of them); and `expire-quarantine` (0, no table).

**The vacuum of Bronze ended in 3 at `cd63cd61`**, the commit that this was first run at: it took the directory of the change data of the erasure for a file that the storage had not let it delete, and would have gone on failing for a week. It was mended in `46e7afac`, and the vacuum quoted above is the one of that commit, which ended in 0.

Not run here, and held by tests alone: the refusal for a batch that is planned, and the 2 for a lease that another run holds (`ErasureSpec`); the vacuum that comes after the table has kept its files long enough and the one that cleans its log, with the two columns of the view filled (`DeletionViewsSpec`, and `ErasedBytesSpec`, which searches every file of the lake for the key and the values of a person); a key that Silver masks (`ErasureSpec`); and a source of files, with its landing zone.

Held by tests: `EraseCommandSpec` (the dry run, what an erasure says of each table and until when, and a table with no row of the keys), `KeysFileSpec` (the file of keys), `ErasureSpec` (Silver behind Bronze, the planned batch, and the vacuum that follows an erasure with its directory), `ExpireQuarantineCommandSpec` (a source with no quarantine), `DeletionViewsSpec` (the view).
