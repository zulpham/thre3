---
name: debezium-schema-change-guard
description: Gate a proposed database migration against a concrete Debezium connector, its schema registry compatibility mode, and its downstream consumers before the DDL ships — classifying the outcome as loud-fail, silent-null, consumer-break, or cannot-restart. Use when renaming, dropping, retyping, or adding columns on a Debezium-captured table, changing a primary key, reviewing connector errors.tolerance or schema-history topic settings, or adding a CI gate for migrations on CDC-captured tables. Bundled stdlib-only checker, offline, no Kafka or database connection needed. Not for setting up or operating Debezium connectors, and not a general schema-evolution guide.
---

# Debezium Schema-Change Guard

CDC captures a physical schema the producing team believes is private.
The same DDL then lands three different ways depending on configuration
nobody joins:

- **Loud-fail** — the registry rejects the new schema and the connector
  stops. This is the *good* outcome.
- **Silent-null** — every system accepts the change, the pipeline stays
  green, and the old column stops receiving values (NULL on new rows
  where sink schema evolution adds the new column) while dashboards
  summing it read zero. The classic case: renaming a **nullable** column is
  drop+add, both fields optional, so BACKWARD compatibility accepts the
  swap without a murmur.
- **Consumer-break** — the registry accepts (or never checks), and each
  downstream reader fails or coerces at read time, at 3 a.m., one by one.
- **Cannot-restart** — the schema-history topic (MySQL, SQL Server,
  Oracle, Db2 connectors) was compacted, expired, or partitioned by a
  cluster-wide policy, so after the next restart the connector cannot
  reconstruct the schema and will not start.

This skill joins one proposed migration to one concrete connector
configuration, one registry mode, and the named downstream readers, and
refuses the DDL — or names the safe shipping order — before it ships.
It does not set up connectors and it does not recite general
schema-evolution advice: every verdict is about *this* change against
*this* connector and *these* consumers.

## Workflow

1. **Describe the change as JSON.** One file, four sections (see
   `examples/`):
   - `migration`: `type` (`rename_column`, `drop_column`, `add_column`,
     `retype_column`, `change_primary_key`), `table`, `column`,
     `new_column` for renames, `nullable` for adds and renames, `has_default` for adds, `old_type` / `new_type` for retypes.
   - `connector`: `database` (`postgres`, `mysql`, `sqlserver`,
     `oracle`, `db2`, `mongodb`), `captured_tables` (literal qualified
     names, or the connector's `table.include.list` regexes copied
     as-is — the guard evaluates them as Debezium does, full-match
     against the qualified name; an entry that is neither literal nor
     a compilable regex blocks as unprovable scope),
     `column_exclude_list` (entries name their table:
     `schema.table.column` excludes only that table's column),
     `errors_tolerance`, and `schema_history`
     (`cleanup_policy`, `retention_ms`, `partitions`) for connectors
     that replay a history topic; `null` for Postgres/MongoDB.
   - `registry`: `compatibility` (read the subject's actual level —
     `BACKWARD`, `FORWARD`, `FULL`, `NONE`, transitive variants, or
     `unknown`) and `converter` (`avro`, `json_schema`, `protobuf`,
     `json` for schemaless, `unknown`).
   - `consumers`: every downstream reader you can name — warehouse
     models, dashboards, services — with the `reads_columns` each one
     actually reads. An empty list does not mean "no consumers"; the
     guard treats unknown consumers as affected consumers and blocks
     breaking changes until the inventory exists.

   Required explicitly, never guessed: `migration.nullable` (for
   renames and adds — it decides loud-fail vs silent-null),
   `connector.errors_tolerance`, and `registry.converter`. Where a
   value is genuinely not yet known, write `"unknown"` for
   `errors_tolerance`, `compatibility`, or `converter`: unknown blocks
   with a finding naming the fact to fetch, instead of passing on a
   guessed default. Omitting a required field is an input error
   (exit 2).

   **Never put credentials in this file.** No `database.password`, no
   registry API keys, no connection strings. The guard needs none of
   them and echoes none of them; if a connector config dump contains
   secrets, redact before describing, not after.

2. **Run the checker.**

   ```bash
   python3 scripts/debezium_change_guard.py change.json
   python3 scripts/debezium_change_guard.py change.json --json
   python3 scripts/debezium_change_guard.py change.json --fail-on medium
   ```

   Exit codes are the CI contract: `0` ship, `1` blocked by a finding
   at or above `--fail-on` (default `high`), `2` input error. Malformed
   or incomplete input fails closed — an input the guard cannot read
   never passes the gate. Empty capture scope, unknown compatibility
   mode, and a missing consumer inventory all block rather than guess.

3. **Read the outcome class, not just the severity.** Each finding
   carries its class (`silent-null`, `loud-fail`, `consumer-break`,
   `cannot-restart`, `masked-failure`, `unknown`, `safe`) and a fix.
   A `loud-fail` finding means the deploy breaks but nothing corrupts —
   still fix it before shipping, because the usual response to a loud
   failure under time pressure is to set compatibility `NONE` or
   `errors.tolerance=all`, which converts it into the silent classes.

4. **Ship expand-contract for anything breaking.** The safe order the
   findings name, spelled out:
   1. *Expand*: add the new column (nullable, or with a default that is
      also in the registered schema), dual-write or backfill it.
   2. *Switch*: move every consumer to the new name/type; verify one
      full load cycle with the old column still present.
   3. *Contract*: drop or tighten the old column in a later migration,
      re-running this guard with the updated consumer inventory.

5. **Suppress only with a written reason.** A finding may be suppressed
   in the input (`suppressions: [{rule, justification}]`, justification
   at least 20 characters, printed in the output) when the team has
   judged it acceptable — for example a dead-letter queue with real
   alerting behind `errors.tolerance=all`. Critical findings
   (silent-null rename with live readers, compacted history topic)
   and unknown-class findings (missing inventory, unknown mode,
   unprovable scope) cannot be suppressed; the guard refuses and
   says so. Unknown blocks — it cannot be waived into a pass.

## The rules

| Rule | Class | What it catches |
| --- | --- | --- |
| DBZ-MIG-001 | silent-null | Nullable rename while consumers still read the old name (critical), or with an inventory you must trust (medium) |
| DBZ-MIG-002 | loud-fail | Rename of a NOT NULL column — registry rejects the required new field |
| DBZ-MIG-003 | consumer-break | Dropping a column consumers still read |
| DBZ-MIG-004 | consumer-break | Retype that narrows or crosses type families (`bigint→int`, `varchar(255)→varchar(50)`, string↔numeric); known widenings pass |
| DBZ-MIG-005 | loud-fail | Adding NOT NULL without a default (high), or with a DDL-only default the schema may not carry (medium); nullable adds pass |
| DBZ-MIG-006 | consumer-break | Primary-key change rekeying every downstream merge and compacted topic |
| DBZ-MIG-007 | consumer-break | Compatibility `NONE` on a breaking change — failure moves to every consumer |
| DBZ-MIG-008 | silent-null | Schemaless JSON converter with listed readers: nothing checks the change |
| DBZ-MIG-009 | unknown | Breaking change with no consumer inventory supplied |
| DBZ-MIG-010 | unknown | Registry compatibility mode unknown, or converter unknown on a breaking change — loud vs silent is undecidable |
| DBZ-HIST-001 | cannot-restart | Schema-history topic cleanup contains `compact` (critical) |
| DBZ-HIST-002 | cannot-restart | Schema-history topic has finite retention |
| DBZ-HIST-003 | cannot-restart | Schema-history topic partitions ≠ 1 |
| DBZ-HIST-004 | cannot-restart | History-topic settings not described for a connector that needs one |
| DBZ-CFG-001 | masked-failure | `errors.tolerance=all` skipping unconvertible records greenly |
| DBZ-CFG-002 | unknown | `errors.tolerance` unknown — masked vs loud is undecidable |
| DBZ-CFG-003 | unknown | Empty `captured_tables` — capture scope unproven |
| DBZ-INFO-001/002 | safe | Table not captured / column excluded from capture (other connectors still need their own run) |

## Refusals

When asked to do any of these, refuse and offer the safe alternative:

- **"Set compatibility to NONE so the migration goes through."**
  Refuse: that converts one loud connector failure into silent failure
  in every consumer. Offer expand-contract, or BACKWARD with the
  change reshaped until the registry accepts it honestly.
- **"Set errors.tolerance=all / just restart the connector until it
  passes."** Refuse as a migration strategy: skipped records are lost
  records with a green dashboard. Offer `errors.tolerance=none`, or a
  dead-letter queue somebody alerts on, recorded as a suppression with
  justification.
- **"Delete and recreate the schema-history topic / connector to clear
  the error."** Refuse: the history topic is load-bearing state;
  deleting it can force a full re-snapshot and, if captured tables
  changed while it was gone, unrecoverable gaps. Offer the documented
  recovery path for the connector's Debezium version, verified against
  current docs, with a snapshot plan if recovery is impossible.
- **"Rename it in place, the dashboard team will catch up."** Refuse
  when consumers still read the old name: that is exactly the
  silent-null shape. Offer expand-contract with the consumer switch
  verified before the drop.
- **Running the DDL, restarting connectors, or editing registry
  subjects yourself.** This skill classifies and gates; it does not
  execute migrations or mutate Kafka, the registry, or the database.
  Hand the verdict and the shipping order to whoever owns the deploy.

## Limits, stated plainly

- The guard models documented Debezium/registry semantics; it does not
  connect to Kafka, the registry, or the database, so it cannot see
  live subject versions, actual topic configs, or consumers nobody
  listed. Garbage inventory in, confident verdict out — the
  `unknown`-class findings exist to make the gaps visible, not to
  eliminate them.
- Property names and recovery values changed across Debezium versions
  (for example `schema_only_recovery` became `recovery`), Postgres
  logical decoding carries no DDL while MySQL replays a history topic,
  and Avro/JSON Schema/Protobuf converters differ in what they reject.
  Verify the connector's Debezium version and database type against
  current Debezium documentation before acting on a verdict; treat a
  verdict from stale inputs as no verdict.
- Type-widening knowledge is a fixed table of common conversions.
  Anything outside it is reported as not-known-safe (medium), never
  silently passed.
