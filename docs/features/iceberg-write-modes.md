# Iceberg Write Modes: Append, Upsert, CDC (SCD 1), History (SCD 2)

A topic → Iceberg job writes its records in one of four **write modes**. You choose the mode in the
Admin UI (**Streaming Jobs → New Job** and **Iceberg Sinks → Add Iceberg Sinks**) or in the job spec
(`sink.write`). The settings are the same as Ontul Flow's Iceberg sink, so a table written by either
product has the same shape.

| Mode | UI label | Rows in the table | Deletes |
|---|---|---|---|
| `append` | Append | one row per record | none; the op column, if there is one, is an ordinary column |
| `upsert` | Upsert | one row per key, the latest | none |
| `cdc` | CDC apply (SCD 1) | one row per key, the latest | `hard` removes the key, `soft` keeps it flagged, `ignore` drops the event |
| `scd2` | History (SCD 2) | one row per **version** of a key | a delete closes the current version |

## The op column

Keyed modes read the kind of each change from the **op column** (default `__op`):

- `d` (any case) deletes the key;
- anything else (`c`, `u`, `r`, empty, or no op column at all) inserts or updates it.

In `cdc` and `scd2` the op column drives the write and is **not** a table column. A Debezium topic
gives you this column with the `ExtractNewRecordState` transform:

```properties
transforms=unwrap
transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState
transforms.unwrap.add.fields=op
transforms.unwrap.delete.tombstone.handling.mode=rewrite
```

`add.fields=op` adds `__op`. `rewrite` turns a delete into a record that carries the row's last values
plus `__op=d`, instead of a tombstone.

**Key the records.** Produce each record with its key as the Kafka message key, as Debezium does. A
key's changes then stay in order in one partition, and the job may run with parallelism > 1
(`append`, `upsert`, `cdc`). Without message keys, two changes of one key can go to different
partitions and be applied out of order.

## CDC apply (SCD Type 1)

```json
"sink": {
  "type": "table", "connectionId": "prod-iceberg", "table": "crm.customers",
  "write": { "mode": "cdc", "keys": ["id"], "delete": "soft",
             "deletedFlag": "is_deleted", "deletedAt": "deleted_at" }
}
```

- `delete: hard` (default): the key is removed with an equality delete.
- `delete: soft`: the row stays, with `deletedFlag = true` and `deletedAt` = the delete time in epoch
  milliseconds. If the key is inserted again, the flag goes back to `false` and `deletedAt` to null.
  The two columns default to `is_deleted` and `deleted_at`.
- `delete: ignore`: delete events are dropped.

## History (SCD Type 2)

```json
"sink": {
  "type": "table", "connectionId": "prod-iceberg", "table": "crm.customers_history",
  "write": { "mode": "scd2", "keys": ["id"], "timeColumn": "updated_at", "deletedFlag": "is_deleted" }
}
```

Every version of a key is a row with `valid_from`, `valid_to` and `is_current`. You can rename these
three columns with `validFrom`, `validTo` and `current`.

- A change closes the key's current version (`valid_to` = the change time, `is_current = false`) and
  adds the change as the new current version (`valid_to` null, `is_current = true`).
- A delete only closes the current version. With `deletedFlag` set, the version a delete closed has
  `deletedFlag = true`. Every other version has `false`.
- A change whose values equal the current version's adds nothing. This keeps a replayed snapshot or
  a resent record from creating versions.
- **Change time**: the `timeColumn` value if set (a timestamp, epoch milliseconds or ISO-8601 text),
  otherwise the time the job applies the change. Within a key, time always moves forward.
- Inside one source batch, a delete followed by an insert of the same key is treated as one update.
  Debezium and Iceberg changelogs send updates this way.
- The job runs with **parallelism 1**: one place closes each key's current version. The form sets it,
  and the server refuses an SCD 2 job with parallelism > 1. SCD 2 does not write to a WAP branch,
  because it reads the current versions from `main`.

The current versions of keys this job has not changed since its last commit are read back from the
table, with equality deletes, position deletes and deletion vectors applied. A restarted job
therefore continues the history it wrote before.

## What all keyed modes share

- **One row per key per commit.** Until the commit, the job keeps only the last change of each key in
  memory. A key changed twice in one commit window leaves one row. A key inserted and deleted in the
  same window leaves nothing (`hard`).
- The buffer is limited by `itdastream.iceberg.keyed.write.buffer.heap.fraction` (share of the heap,
  default `0.25`). Over the limit the job fails and says why. If that happens, commit more often
  (`commitIntervalMs`) or raise the setting.
- Keyed jobs commit from each consumer, not through the controller's single committer. If a keyed
  commit fails, the job fails and reads the changes again from the committed offsets, so no change is
  skipped. Writing a key again gives the same result.
- A table the job creates gets the columns the mode needs. On an **existing** table, the key columns
  and (for soft delete) the flag columns must already be there. If they are not, the job refuses to
  start and names the missing column.
- New tables are Iceberg **format-version 3** (`itdastream.iceberg.default.format.version`). The modes
  work the same on version 2 tables.

## Checked when saved

`POST /admin/streaming/jobs` answers **400** with the reason, and saves nothing, when:

- the mode is unknown;
- a keyed mode has no `keys`;
- the sink is not an Iceberg table;
- a column is used twice;
- the CDC delete is not `hard`, `soft` or `ignore`;
- an SCD 2 job has parallelism > 1 or a WAP branch.

Jobs saved before write modes existed carry `sink.upsertKeys`. They keep working as `mode: upsert`.

## Settings

| Key | Default | Meaning |
|---|---|---|
| `itdastream.iceberg.keyed.write.buffer.heap.fraction` | `0.25` | Share of the JVM heap one keyed write may hold until its commit. |
| `itdastream.iceberg.scd2.lookup.keys` | `500` | SCD 2: keys whose current version is read from the table in one scan. |
| `itdastream.iceberg.default.format.version` | `3` | Format version of tables the sink creates. |
