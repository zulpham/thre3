#!/usr/bin/env python3
"""Gate a proposed DDL change against a concrete Debezium connector.

Reads one JSON description of (migration x connector config x schema
registry mode x downstream consumers) and classifies what the change
will do downstream: loud-fail, silent-null, consumer-break,
cannot-restart, or safe. Exit 1 when a blocking finding stands, 0 when
the change may ship, 2 on malformed input (fail closed: an input the
guard cannot read never passes the gate).

Stdlib only. Reads only the file named on the command line. No network,
no credentials, no subprocess. Connector secrets must never be put in
the input; the guard neither needs nor echoes them.
"""

import argparse
import json
import re
import sys
from pathlib import Path

MIGRATION_TYPES = {
    "rename_column", "drop_column", "add_column",
    "retype_column", "change_primary_key",
}
DATABASES = {"postgres", "mysql", "sqlserver", "oracle", "db2", "mongodb"}
# Connectors that replay a schema-history topic to restart.
HISTORY_DATABASES = {"mysql", "sqlserver", "oracle", "db2"}
COMPATIBILITIES = {
    "BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE",
    "FULL", "FULL_TRANSITIVE", "NONE", "unknown",
}
CONVERTERS = {"avro", "json_schema", "protobuf", "json", "unknown"}
SEVERITY_RANK = {"info": 0, "medium": 1, "high": 2, "critical": 3}
MAX_INPUT_BYTES = 1_000_000

TYPE_SYNONYMS = {
    "integer": "int", "int4": "int", "int8": "bigint", "int2": "smallint",
    "character varying": "varchar", "character": "char",
    "double precision": "double", "boolean": "bool",
    "decimal": "numeric", "timestamp without time zone": "timestamp",
    "timestamp with time zone": "timestamptz",
}
# Known widening conversions (old -> set of safe new types).
WIDENING = {
    "smallint": {"int", "bigint", "numeric", "float", "double"},
    "int": {"bigint", "numeric", "double"},
    "bigint": {"numeric"},
    "float": {"double"},
    "real": {"double"},
    "char": {"varchar", "text"},
    "varchar": {"text"},
}
# Conversions that silently lose precision (float mantissas: 24/53 bits).
LOSSY = {
    ("bigint", "double"), ("bigint", "float"), ("bigint", "real"),
    ("int", "float"), ("int", "real"),
    ("numeric", "double"), ("numeric", "float"), ("numeric", "real"),
}
KNOWN_TYPES = {
    "char", "varchar", "text", "smallint", "int", "bigint", "numeric",
    "float", "real", "double", "bool", "date", "time", "timestamp",
    "timestamptz", "uuid", "json", "jsonb", "bytea", "blob",
}
STRING_TYPES = {"char", "varchar", "text"}
NUMERIC_TYPES = {"smallint", "int", "bigint", "numeric", "float", "real", "double"}


class InputError(Exception):
    pass


def clean_ident(value):
    """Identifiers are echoed in findings; strip anything else."""
    text = re.sub(r"[^A-Za-z0-9_.$-]", "?", str(value))
    return text[:64] or "?"


def require(cond, message):
    if not cond:
        raise InputError(message)


def as_str(obj, key, where, required=True, default=None):
    value = obj.get(key, default)
    if value is None:
        require(not required, f"{where}.{key} is required")
        return None
    require(isinstance(value, str) and value.strip(),
            f"{where}.{key} must be a non-empty string")
    return value.strip()


def as_bool(obj, key, where, default=None):
    value = obj.get(key, default)
    require(isinstance(value, bool), f"{where}.{key} must be true or false")
    return value


def as_str_list(obj, key, where):
    value = obj.get(key, [])
    require(isinstance(value, list)
            and all(isinstance(v, str) and v.strip() for v in value),
            f"{where}.{key} must be a list of non-empty strings")
    return [v.strip() for v in value]


def _required_nullable(mig):
    require("nullable" in mig,
            "migration.nullable is required for rename_column/add_column: "
            "it decides loud-fail vs silent-null and is never guessed")
    return as_bool(mig, "nullable", "migration")


def validate(doc):
    require(isinstance(doc, dict) and doc, "input must be a non-empty JSON object")
    for section in ("migration", "connector", "registry", "consumers"):
        require(section in doc, f"missing required section: {section}")
    mig, con, reg = doc["migration"], doc["connector"], doc["registry"]
    require(isinstance(mig, dict) and mig, "migration must be a non-empty object")
    require(isinstance(con, dict) and con, "connector must be a non-empty object")
    require(isinstance(reg, dict) and reg, "registry must be a non-empty object")
    require(isinstance(doc["consumers"], list), "consumers must be a list")

    mtype = as_str(mig, "type", "migration")
    require(mtype in MIGRATION_TYPES,
            f"migration.type must be one of {sorted(MIGRATION_TYPES)}")
    mig_out = {
        "type": mtype,
        "table": as_str(mig, "table", "migration"),
        "column": as_str(mig, "column", "migration",
                         required=mtype != "change_primary_key"),
        "new_column": as_str(mig, "new_column", "migration",
                             required=mtype == "rename_column"),
        "nullable": _required_nullable(mig)
        if mtype in ("rename_column", "add_column") else None,
        "has_default": as_bool(mig, "has_default", "migration", default=False)
        if mtype == "add_column" else None,
        "old_type": as_str(mig, "old_type", "migration",
                           required=mtype == "retype_column"),
        "new_type": as_str(mig, "new_type", "migration",
                           required=mtype == "retype_column"),
    }

    database = as_str(con, "database", "connector").lower()
    require(database in DATABASES,
            f"connector.database must be one of {sorted(DATABASES)}")
    errors_tolerance = as_str(con, "errors_tolerance", "connector").lower()
    require(errors_tolerance in ("none", "all", "unknown"),
            "connector.errors_tolerance must be 'none', 'all', or "
            "'unknown' (unknown blocks; it is never guessed as 'none')")
    history = con.get("schema_history")
    if history is not None:
        require(isinstance(history, dict) and history,
                "connector.schema_history must be an object or null")
        unknown_keys = set(history) - {"cleanup_policy", "retention_ms",
                                       "partitions"}
        require(not unknown_keys,
                "connector.schema_history has unknown keys "
                f"{sorted(unknown_keys)} (a typo here would silently "
                "guess the safe value)")
        for key in ("cleanup_policy", "retention_ms", "partitions"):
            require(key in history,
                    f"connector.schema_history.{key} is required when "
                    "schema_history is described; it is never guessed")
        cleanup = as_str(history, "cleanup_policy",
                         "connector.schema_history").lower()
        retention = history["retention_ms"]
        partitions = history["partitions"]
        require(isinstance(retention, int) and not isinstance(retention, bool)
                and (retention == -1 or retention > 0),
                "connector.schema_history.retention_ms must be -1 "
                "(infinite) or a positive integer; 0 expires immediately")
        require(isinstance(partitions, int)
                and not isinstance(partitions, bool) and partitions >= 1,
                "connector.schema_history.partitions must be an integer >= 1")
        history = {"cleanup_policy": cleanup, "retention_ms": retention,
                   "partitions": partitions}
    if mtype == "rename_column":
        require(mig_out["column"].lower() != mig_out["new_column"].lower(),
                "migration.new_column must differ from migration.column")

    con_out = {
        "database": database,
        "captured_tables": as_str_list(con, "captured_tables", "connector"),
        "column_exclude_list": as_str_list(con, "column_exclude_list", "connector"),
        "errors_tolerance": errors_tolerance,
        "schema_history": history,
    }

    compatibility = as_str(reg, "compatibility", "registry").upper()
    if compatibility == "UNKNOWN":
        compatibility = "unknown"
    require(compatibility in COMPATIBILITIES,
            f"registry.compatibility must be one of {sorted(COMPATIBILITIES)}")
    converter = as_str(reg, "converter", "registry").lower()
    require(converter in CONVERTERS,
            f"registry.converter must be one of {sorted(CONVERTERS)}")
    reg_out = {"compatibility": compatibility, "converter": converter}

    consumers = []
    for i, consumer in enumerate(doc["consumers"]):
        where = f"consumers[{i}]"
        require(isinstance(consumer, dict) and consumer,
                f"{where} must be a non-empty object")
        consumers.append({
            "name": as_str(consumer, "name", where),
            "reads_columns": as_str_list(consumer, "reads_columns", where),
        })

    suppressions = doc.get("suppressions", [])
    require(isinstance(suppressions, list), "suppressions must be a list")
    supp_out = []
    for i, supp in enumerate(suppressions):
        where = f"suppressions[{i}]"
        require(isinstance(supp, dict), f"{where} must be an object")
        rule = as_str(supp, "rule", where)
        justification = as_str(supp, "justification", where)
        require(len(justification) >= 20,
                f"{where}.justification must explain the decision "
                f"in at least 20 characters")
        supp_out.append({"rule": rule, "justification": justification})

    return {"migration": mig_out, "connector": con_out, "registry": reg_out,
            "consumers": consumers, "suppressions": supp_out}


def bare_name(qualified):
    return qualified.rsplit(".", 1)[-1].lower()


REGEX_META = set(".*+?[](){}|^$") | {"\\"}


def table_captured(table, captured_tables):
    """True / False / "unknown".

    Entries may be literal table names or Debezium table.include.list
    regexes (full-match against the qualified name, as Debezium does).
    An entry that is neither a literal match nor a compilable regex
    makes the scope unprovable: "unknown", never a guessed pass.
    """
    target_full, target_bare = table.lower(), bare_name(table)
    unknown = False
    for entry in captured_tables:
        e = entry.strip()
        if e in ("*", ".*"):
            return True
        if e.lower() == target_full or bare_name(e) == target_bare \
                and not (set(e) & REGEX_META - {"."}):
            return True
        if set(e) & REGEX_META:
            try:
                if re.fullmatch(e, table, flags=re.IGNORECASE) or \
                        re.fullmatch(e, target_bare, flags=re.IGNORECASE):
                    return True
            except re.error:
                unknown = True
    return "unknown" if unknown else False


def column_excluded(table, column, exclude_list):
    if column is None:
        return False
    col = column.lower()
    for entry in exclude_list:
        parts = entry.lower().split(".")
        if parts[-1] != col:
            continue
        if len(parts) == 1:
            return True
        # table.column or schema.table.column: the table part must be
        # this table — a same-named column on another table excludes
        # nothing here.
        if parts[-2] == bare_name(table) or \
                ".".join(parts[:-1]) == table.lower():
            return True
    return False


def parse_type(raw):
    match = re.match(
        r"^\s*([a-zA-Z ]+?)\s*(?:\((\d+)(?:\s*,\s*(\d+))?\))?\s*$", raw)
    if not match:
        return "unrecognized", None, None
    base = TYPE_SYNONYMS.get(match.group(1).strip().lower(),
                             match.group(1).strip().lower())
    if base not in KNOWN_TYPES:
        base = "unrecognized"
    length = int(match.group(2)) if match.group(2) else None
    scale = int(match.group(3)) if match.group(3) else None
    return base, length, scale


def classify_retype(old_raw, new_raw):
    """Return (verdict, detail): safe / narrowing / incompatible / unknown."""
    old, old_len, old_scale = parse_type(old_raw)
    new, new_len, new_scale = parse_type(new_raw)
    if "unrecognized" in (old, new):
        return "unknown", "a type name the guard does not recognize"
    if old == new:
        if old in STRING_TYPES:
            if new_len is not None and (old_len is None or new_len < old_len):
                return "narrowing", \
                    f"{old}({old_len or 'unbounded'}) -> {new}({new_len}) truncates"
            return "safe", f"{old} -> {new}"
        if old == "numeric" and None not in (old_len, new_len):
            old_int = old_len - (old_scale or 0)
            new_int = new_len - (new_scale or 0)
            if (new_scale or 0) < (old_scale or 0) or new_int < old_int:
                return "narrowing", \
                    f"numeric({old_len},{old_scale or 0}) -> " \
                    f"numeric({new_len},{new_scale or 0}) truncates"
            return "safe", f"{old} -> {new}"
        return "safe", f"{old} -> {new}"
    if (old, new) in LOSSY:
        return "narrowing", f"{old} -> {new} loses numeric precision"
    if new in WIDENING.get(old, set()):
        return "safe", f"{old} -> {new} is a known widening"
    if old in WIDENING.get(new, set()):
        return "narrowing", f"{old} -> {new} narrows the value range"
    if (old in STRING_TYPES) != (new in STRING_TYPES) \
            or (old in NUMERIC_TYPES) != (new in NUMERIC_TYPES) \
            or "bool" in (old, new):
        return "incompatible", f"{old} -> {new} crosses type families"
    return "unknown", f"{old} -> {new} is not a known-safe conversion"


def audit(doc):
    mig, con, reg = doc["migration"], doc["connector"], doc["registry"]
    consumers = doc["consumers"]
    findings = []

    def add(rule, severity, outcome, title, detail, fix):
        findings.append({"rule": rule, "severity": severity,
                         "outcome": outcome, "title": title,
                         "detail": detail, "fix": fix})

    table = clean_ident(mig["table"])
    column = clean_ident(mig["column"]) if mig["column"] else None
    compat = reg["compatibility"]
    breaking = mig["type"] in ("rename_column", "drop_column",
                               "retype_column", "change_primary_key")

    # --- schema-history topic: cannot-restart class ---------------------
    if con["database"] in HISTORY_DATABASES:
        history = con["schema_history"]
        if history is None:
            add("DBZ-HIST-004", "high", "cannot-restart",
                "schema-history topic not described for a connector that needs one",
                f"the {con['database']} connector replays its schema-history "
                "topic on restart; without its topic settings the guard "
                "cannot prove the connector can restart after this change",
                "describe the history topic (cleanup.policy=delete, "
                "retention.ms=-1, partitions=1) in the input and verify "
                "it in the cluster before shipping")
        else:
            if "compact" in history["cleanup_policy"]:
                add("DBZ-HIST-001", "critical", "cannot-restart",
                    "schema-history topic is compacted",
                    "compaction deletes older DDL records from the history "
                    "timeline; the connector then cannot reconstruct the "
                    "schema at its restart offset and will not start",
                    "set cleanup.policy=delete on the history topic and "
                    "exclude it from cluster-wide compaction policies; "
                    "never delete or recreate the topic to 'fix' it")
            if history["retention_ms"] > 0:
                add("DBZ-HIST-002", "high", "cannot-restart",
                    "schema-history topic has finite retention",
                    "retention deletes the DDL timeline on a timer; after "
                    "it expires the connector cannot restart and recovery "
                    "may need a full re-snapshot",
                    "set retention.ms=-1 on the history topic")
            if history["partitions"] != 1:
                add("DBZ-HIST-003", "high", "cannot-restart",
                    "schema-history topic does not have exactly one partition",
                    "DDL order across partitions is not total, so replay "
                    "can apply schema changes out of order",
                    "recreate the connector with a single-partition history "
                    "topic before relying on restart recovery")

    # --- connector settings that mask failure ---------------------------
    if con["errors_tolerance"] == "all":
        add("DBZ-CFG-001", "high", "masked-failure",
            "errors.tolerance=all masks connector failure",
            "with tolerance=all, records the connector cannot convert or "
            "produce are skipped and the connector stays green; a breaking "
            "schema change becomes silent data loss instead of a loud stop",
            "set errors.tolerance=none for schema-bearing connectors, or "
            "route failures to a dead-letter queue that someone alerts on")

    if con["errors_tolerance"] == "unknown":
        add("DBZ-CFG-002", "high", "unknown",
            "errors.tolerance unknown",
            "whether unconvertible records stop the connector or are "
            "skipped greenly is undecidable from this input; unknown "
            "never passes as 'none'",
            "read errors.tolerance from the connector config and put "
            "the actual value in the input")

    # --- capture scope ----------------------------------------------------
    if not con["captured_tables"]:
        add("DBZ-CFG-003", "high", "unknown",
            "capture scope unknown",
            "captured_tables is empty, so the guard cannot tell whether "
            f"{table} is captured at all; an unproven scope never passes",
            "list the connector's captured tables (table.include.list) "
            "in the input")
        captured = False
    else:
        captured = table_captured(mig["table"], con["captured_tables"])
        if captured == "unknown":
            add("DBZ-CFG-003", "high", "unknown",
                "capture scope unprovable from captured_tables",
                "an entry in captured_tables is neither a literal table "
                "name nor a compilable Debezium include-list regex, so "
                f"whether {table} is captured cannot be proven",
                "write captured_tables as literal qualified names or "
                "valid full-match regexes copied from table.include.list")
            captured = False
        elif not captured:
            add("DBZ-INFO-001", "info", "safe",
                "table is not captured by this connector",
                f"{table} is not in captured_tables, so this migration "
                "does not flow through this connector; other connectors "
                "capturing it need their own run of this guard",
                "no action for this connector")
    excluded = captured and mig["type"] != "change_primary_key" \
        and column_excluded(
        mig["table"], mig["column"], con["column_exclude_list"])
    if excluded:
        add("DBZ-INFO-002", "info", "safe",
            "column is excluded from capture",
            f"{table}.{column} is in column_exclude_list, so consumers "
            "of this connector never received it",
            "confirm no consumer reads it from another connector")

    if not captured or excluded:
        return findings

    def reads_column(consumer):
        if not mig["column"]:
            return False
        for r in consumer["reads_columns"]:
            rl = r.strip().lower()
            if rl in ("*", "*.*") or rl.endswith(".*") and \
                    rl[:-2].rsplit(".", 1)[-1] == bare_name(mig["table"]):
                return True  # SELECT * reads the column too
            if bare_name(r) == mig["column"].lower():
                return True
        return False

    readers = [clean_ident(c["name"]) for c in consumers
               if reads_column(c)]
    reader_text = ", ".join(readers) if readers else "no listed consumer"

    if breaking and not consumers:
        add("DBZ-MIG-009", "high", "unknown",
            "no consumer inventory supplied for a breaking change",
            "a rename, drop, retype, or primary-key change cannot be "
            "proven safe without knowing who reads the column; unknown "
            "consumers are treated as affected consumers",
            "list every downstream reader of the table (warehouse models, "
            "dashboards, services) in consumers, even if reads_columns "
            "is empty for each")

    if compat == "unknown" and reg["converter"] != "json":
        add("DBZ-MIG-010", "high", "unknown",
            "schema registry compatibility mode unknown",
            "whether this change fails loudly or passes silently is "
            "decided by the compatibility mode; unknown mode, no verdict",
            "read the subject's compatibility level from the registry "
            "and put it in the input")
    if compat == "NONE" and breaking:
        add("DBZ-MIG-007", "high", "consumer-break",
            "compatibility NONE moves the failure to every consumer",
            "with no compatibility check the registry accepts anything, "
            "so a breaking change surfaces at read time in each consumer "
            "instead of once, loudly, at the connector",
            "set BACKWARD (or FULL) compatibility; never set NONE to "
            "force a migration through")

    if reg["converter"] == "unknown" and breaking:
        add("DBZ-MIG-010", "high", "unknown",
            "converter unknown for a breaking change",
            "whether anything checks this change at all depends on the "
            "converter (registry-backed vs schemaless JSON); unknown "
            "converter, no verdict on a breaking change",
            "read the value converter from the connector config and "
            "put it in the input")

    schemaless = reg["converter"] == "json"
    if schemaless and breaking and readers:
        add("DBZ-MIG-008", "high", "silent-null",
            "schemaless JSON converter: nothing checks the change",
            "without a schema registry contract, consumers reading "
            f"{column} ({reader_text}) receive the new shape with no "
            "rejection anywhere; missing fields read as null",
            "move to a registry-backed converter (Avro/JSON Schema/"
            "Protobuf) or ship expand-contract and switch consumers first")

    # --- the migration itself ---------------------------------------------
    if mig["type"] == "rename_column":
        new_column = clean_ident(mig["new_column"])
        if mig["nullable"]:
            if readers:
                add("DBZ-MIG-001", "critical", "silent-null",
                    "nullable rename passes every check and nulls the old column",
                    f"rename is drop+add: {column} and {new_column} are "
                    "both optional, so the registry accepts the swap, "
                    f"schema evolution adds {new_column}, and {column} "
                    f"receives NULL on every new row while {reader_text} "
                    "still read(s) it — green everywhere, zeros downstream",
                    "expand-contract instead: add the new column, dual-write "
                    "or backfill, switch every consumer to the new name, "
                    "drop the old column in a later migration")
            elif consumers:
                add("DBZ-MIG-001", "medium", "silent-null",
                    "nullable rename with no listed reader of the old name",
                    f"the registry will accept the {column} -> {new_column} "
                    "swap silently; safety rests entirely on the consumer "
                    "inventory being complete",
                    "confirm the inventory covers dashboards and ad-hoc "
                    "queries, or ship expand-contract")
        else:
            add("DBZ-MIG-002", "high", "loud-fail",
                "rename of a NOT NULL column is rejected by the registry",
                f"{new_column} arrives as a required field with no default: "
                "under BACKWARD/FULL compatibility the registry rejects it "
                "and the connector fails loudly — the good outcome, but "
                "the deploy still breaks — while FORWARD or NONE subjects "
                "accept it into the silent-null shape instead",
                "expand-contract: add nullable, backfill, switch "
                "consumers, then tighten and drop the old column")

    elif mig["type"] == "drop_column":
        if readers:
            add("DBZ-MIG-003", "high", "consumer-break",
                "dropping a column that consumers still read",
                f"{reader_text} reads {table}.{column}; after the drop "
                "the field stops arriving and strict consumers fail at "
                "deserialization while lenient ones read null",
                "switch every reader off the column first, verify one "
                "full load cycle, then drop")
        elif consumers:
            add("DBZ-MIG-003", "medium", "consumer-break",
                "drop with no listed reader",
                f"no listed consumer reads {column}; safety rests on "
                "the inventory being complete",
                "confirm dashboards and ad-hoc queries are inventoried")

    elif mig["type"] == "add_column":
        if not mig["nullable"] and not mig["has_default"]:
            add("DBZ-MIG-005", "high", "loud-fail",
                "adding a NOT NULL column without a default",
                f"{column} arrives as a required field with no default: "
                "BACKWARD/FULL registries reject it, and existing rows "
                "have no value to emit",
                "add it nullable or with a default, backfill, then "
                "tighten to NOT NULL in a later migration")
        elif not mig["nullable"] and mig["has_default"]:
            add("DBZ-MIG-005", "medium", "loud-fail",
                "NOT NULL column with default: check the converter",
                "Avro readers need the default in the registered schema, "
                "not only in the DDL; a DDL-only default still rejects",
                "confirm the default is present in the new schema version")
        else:
            add("DBZ-MIG-005", "info", "safe",
                "adding a nullable column is backward compatible",
                f"{column} is optional for every existing reader",
                "no action; consumers may adopt it when ready")

    elif mig["type"] == "retype_column":
        verdict, detail = classify_retype(mig["old_type"], mig["new_type"])
        if verdict == "safe":
            add("DBZ-MIG-004", "info", "safe",
                "type change is a known widening", detail,
                "confirm strict consumers accept the wider type")
        elif verdict == "unknown":
            add("DBZ-MIG-004", "medium", "consumer-break",
                "type change is not a known-safe conversion", detail,
                "prove the conversion on production-shaped values, or "
                "add a new column and migrate consumers")
        else:
            add("DBZ-MIG-004", "high", "consumer-break",
                f"type change is {verdict}",
                f"{detail}; strongly-typed consumers fail at "
                "deserialization and lenient ones coerce or null the "
                f"value ({reader_text})",
                "add a new column of the new type, dual-write/backfill, "
                "switch consumers, drop the old column later")

    elif mig["type"] == "change_primary_key":
        add("DBZ-MIG-006", "high", "consumer-break",
            "primary-key change rekeys every downstream merge",
            "the message key changes shape, so compacted topics keep "
            "both keys, upserts keyed on the old PK duplicate rows, and "
            "the connector may need a re-snapshot to emit consistent keys",
            "treat as a new table: snapshot into a new topic/table, "
            "switch consumers, retire the old one; do not rekey in place")

    return findings


def apply_suppressions(findings, suppressions):
    by_rule = {s["rule"]: s for s in suppressions}
    kept, suppressed = [], []
    for finding in findings:
        supp = by_rule.get(finding["rule"])
        if supp and finding["severity"] != "critical" \
                and finding["outcome"] != "unknown":
            suppressed.append({**finding,
                               "justification": supp["justification"]})
        else:
            if supp:
                finding = {**finding, "detail": finding["detail"]
                           + " (a suppression was supplied and refused: "
                             "critical and unknown-class findings cannot "
                             "be suppressed)"}
            kept.append(finding)
    return kept, suppressed


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Gate a DDL change against a Debezium connector, "
                    "its registry mode, and its consumers.")
    parser.add_argument("input", help="JSON change description, or - for stdin")
    parser.add_argument("--json", action="store_true",
                        help="emit findings as JSON")
    parser.add_argument("--fail-on", choices=("medium", "high", "critical"),
                        default="high",
                        help="lowest severity that blocks (default high)")
    args = parser.parse_args(argv)

    try:
        if args.input == "-":
            raw = sys.stdin.buffer.read(MAX_INPUT_BYTES + 1).decode("utf-8")
        else:
            path = Path(args.input)
            require(path.is_file(), f"input file not found: {args.input}")
            require(path.stat().st_size <= MAX_INPUT_BYTES,
                    "input file exceeds 1 MB")
            raw = path.read_text(encoding="utf-8")
        require(len(raw.encode("utf-8")) <= MAX_INPUT_BYTES,
                "input exceeds 1 MB")
        doc = json.loads(
            raw,
            parse_constant=lambda c: (_ for _ in ()).throw(
                InputError(f"non-finite number not allowed: {c}")))
        validated = validate(doc)
    except InputError as exc:
        print(f"input error: {exc}", file=sys.stderr)
        return 2
    except (OSError, UnicodeDecodeError, json.JSONDecodeError,
            RecursionError) as exc:
        print(f"input error: cannot read change description ({exc})",
              file=sys.stderr)
        return 2

    findings, suppressed = apply_suppressions(
        audit(validated), validated["suppressions"])
    findings.sort(key=lambda f: -SEVERITY_RANK[f["severity"]])
    threshold = SEVERITY_RANK[args.fail_on]
    blocking = [f for f in findings
                if SEVERITY_RANK[f["severity"]] >= threshold]
    verdict = "BLOCK" if blocking else "PASS"

    if args.json:
        print(json.dumps({"verdict": verdict, "findings": findings,
                          "suppressed": suppressed}, indent=2))
    else:
        for f in findings:
            print(f"[{f['severity'].upper()}] {f['rule']} "
                  f"({f['outcome']}) {f['title']}")
            print(f"  {f['detail']}")
            print(f"  fix: {f['fix']}")
        for f in suppressed:
            print(f"[SUPPRESSED] {f['rule']} ({f['outcome']}) {f['title']}")
            clean = re.sub(r"\s+", " ", f["justification"])[:200]
            print(f"  justification: {clean}")
        print(f"verdict: {verdict} — {len(blocking)} blocking, "
              f"{len(findings)} finding(s), {len(suppressed)} suppressed")
    return 1 if blocking else 0


if __name__ == "__main__":
    sys.exit(main())
