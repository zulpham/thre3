# Changelog

## v1.0.0 — 2026-12-25

First release. Pre-deploy gate joining a proposed DDL migration to a
concrete Debezium connector configuration, schema registry
compatibility mode, and downstream consumer inventory, classifying the
outcome as loud-fail, silent-null, consumer-break, or cannot-restart.
Bundled stdlib-only checker (`scripts/debezium_change_guard.py`) with
CI exit codes, fail-closed input handling, justified suppressions
(refused for critical findings), three examples (silent-null rename,
safe nullable add, compacted schema-history topic), and 39 automated
eval cases plus 5 agent-behavior evals.
