# migrations/

Rules for changing the database schema. The root [AGENTS.md](../AGENTS.md)
applies too; the step by step is in the
[add a migration recipe](https://dexaflow.dexadata.ai/contribute/recipes/add-a-migration/).

- **Numbers are contiguous.** Up versions run 1..N with no gap and no
  duplicate, and every `NNN_name.up.sql` has an `NNN_name.down.sql` with the
  same name (`sequence_test.go`). When another PR took your number, renumber
  yours to the next free one when you merge `main`. Never renumber a migration
  that already shipped in a release: an upgraded database would skip or repeat
  it.
- **Every up has a down.** When a change cannot be undone (a data fix, an enum
  value), the down file is a comment saying why it is a no-op, and the up must
  be safe to apply again. CONTRIBUTING.md, "Writing a Migration", has the
  longer form of these rules.
- **Concurrent index builds do not use `IF NOT EXISTS`.** An interrupted
  `CREATE INDEX CONCURRENTLY` leaves an INVALID index with the final name; with
  `IF NOT EXISTS` the retry would skip it and record the migration as applied.
- **Bound lock waits.** A statement that takes a strong lock on a large table
  runs in a transaction with `SET LOCAL lock_timeout`, so it fails fast and can
  be retried instead of queuing every other query behind it.
- **No blocking lock on a large table.** `lock_safety_test.go` reads every
  migration after 058 and refuses, on the tables in `LargeTables`
  (`lock_safety.go`), a non-concurrent index or reindex, a rewrite, a column
  type change, `SET NOT NULL`, a `NOT NULL` column without a default, a
  volatile default, a `CHECK` or foreign key validated in place, a `UNIQUE` or
  primary key not built from an existing index, an explicit `LOCK`, a
  full-table `UPDATE` or `DELETE`, and an `ALTER TABLE` in a file with no
  `lock_timeout` (#2312). Each failure names the safe pattern. A finding with
  no safe pattern goes in `lock_exceptions.txt` with its reason; an exception
  that matches nothing fails too. A table the same file creates is empty and
  not checked. A new table that will grow joins `LargeTables`.
- **Built-in roles change for every tenant.** A migration that adds, changes or
  revokes a built-in role or grant joins on `roles.is_system`; it never names
  the `default` tenant alone (`tenant_roles_test.go`). Custom roles are never
  touched.
- **Only `default` is seeded.** No migration creates another tenant
  (`tenant_seed_test.go`).
- **Patch releases** may carry a migration only when it meets the safety bar of
  [ADR 0068](https://dexaflow.dexadata.ai/project/adrs/0068-patch-content-gated-by-safety/):
  additive, compatible with the previous patch's binary, down file tested.
- **Write every migration as expand/contract (ADR 0090).** A release only adds:
  columns that are nullable or have a constant default, new tables, or new
  indexes. The binary of the previous release must continue to boot and run
  cleanly on the new schema, ensuring that `helm rollback` is safe without an
  immediate database downgrade. Removals, renames, and new non-null columns
  without defaults take place in a contract step at least one minor release
  later, after all supported binaries no longer read the old schema structure.
- **Every down file declares its rollback class** (#2671), from 064 on: a
  line `-- rollback: lossless` when running it loses no data the previous
  release had, or `-- rollback: restore` when undoing the migration needs the
  pre-upgrade backup (`rollback_marker_test.go`). The release body's Rollback
  section is the most severe class of the release's new migrations.
- **Every migration has a recovery row.** Add it to the table under
  "An interrupted migration" in `website/content/operate/upgrades/version-notes.md`: the
  version left dirty, what to do before `force`, and the version to force,
  which is the one whose schema the database holds when the file is cut
  short. Read it off the file: a single transaction rolls back, a
  concurrent index build leaves an INVALID index, a statement after the
  `COMMIT` leaves the first part applied. `TestEveryMigrationHasARecoveryRow`
  fails while a file has no row.
- After a schema change, regenerate the queries with `make sqlc` and test with
  `make test-integration`.
