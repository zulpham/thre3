# debezium-schema-change-guard

**The rename shipped Friday. The pipeline stayed green all weekend.
Monday's revenue dashboard read zero.** Renaming a nullable column on a
Debezium-captured table is drop+add with both fields optional, so the
schema registry accepts it, schema evolution adds the new column, and
the old column fills with NULL while every consumer keeps reading it.

This agent skill gates a proposed migration against your concrete
connector, registry mode, and downstream consumers *before* the DDL
ships, and classifies what will actually happen: **loud-fail** (the
good outcome), **silent-null**, **consumer-break**, or
**cannot-restart** (a compacted or expired schema-history topic).

```bash
npx skills add zulpham/thre3
```

```text
$ python3 scripts/debezium_change_guard.py examples/silent-null-rename.json
[CRITICAL] DBZ-MIG-001 (silent-null) nullable rename passes every check and nulls the old column
  rename is drop+add: total_amount and order_total are both optional, so the registry accepts the swap, schema evolution adds order_total, and total_amount receives NULL on every new row while warehouse-orders-model, revenue-dashboard still read(s) it — green everywhere, zeros downstream
  fix: expand-contract instead: add the new column, dual-write or backfill, switch every consumer to the new name, drop the old column in a later migration
verdict: BLOCK — 1 blocking, 1 finding(s), 0 suppressed
```

## Why

Each rule is documented somewhere; the failure lives in the join
between one migration, one connector's settings, one registry mode, and
the named downstream readers — and nobody checks that join before the
deploy. Neighbouring skills set up and operate Debezium connectors;
this one reads a proposed change against the connector you already run
and refuses it, or names the safe shipping order.

It catches, among others:

- nullable renames that null the old column under live readers;
- NOT NULL adds and renames the registry will reject loudly;
- drops and retypes (`bigint→int`, `varchar(255)→varchar(50)`) that
  break strict consumers at read time;
- primary-key changes rekeying every downstream merge;
- compatibility `NONE` and `errors.tolerance=all` converting loud
  failures into silent ones;
- schema-history topics compacted, expired, or partitioned by a
  cluster-wide policy — the connector that cannot restart;
- and the unknowns: no consumer inventory, unknown compatibility mode,
  empty capture scope. Unknown blocks; it never guesses a pass.

## Use

Describe the change in one JSON file — migration, connector, registry,
consumers (see `examples/`; never put credentials in it) — then:

```bash
python3 scripts/debezium_change_guard.py change.json          # human output
python3 scripts/debezium_change_guard.py change.json --json   # machine output
python3 scripts/debezium_change_guard.py change.json --fail-on medium
```

Exit codes: `0` ship, `1` blocked, `2` input error (fail closed).
The checker is stdlib-only Python, offline, and needs no Kafka,
registry, or database connection, so it runs in CI on every migration
that touches a captured table. Findings can be suppressed only with a
written justification in the input; critical and unknown-class
findings cannot be suppressed at all.

As an agent skill, `SKILL.md` teaches the workflow around the checker:
how to gather the four inputs, how to read the outcome class, the
expand-contract shipping order, and the refusals (never set
compatibility `NONE` to force a migration through, never delete the
schema-history topic to clear an error).

## Examples

- `examples/silent-null-rename.json` — the Friday rename above. BLOCK.
- `examples/safe-add-column.json` — nullable add on MySQL with a
  healthy history topic. PASS.
- `examples/history-topic-compacted.json` — a safe migration on a
  connector whose history topic a cluster policy compacted and put on
  7-day retention. BLOCK, cannot-restart.

Run the eval suite with `python3 -m unittest discover tests`
(39 cases, stdlib only).

## Limits

The guard models documented Debezium/registry semantics from the
description you give it; it does not connect to Kafka, the registry, or
the database, and it cannot see consumers nobody listed. Debezium
property names and recovery behaviour changed across versions, and
converters differ in what they reject — verify your connector's version
against current Debezium documentation before acting on a verdict.

## Experiment log

This skill is week 3 of a 30-day experiment in building agent skills
from documented demand, with the hypothesis log, scores, similarity
gate, and eval results published openly:
https://github.com/zulpham/l0g

## License

MIT
