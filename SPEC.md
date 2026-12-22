### Backend capability during container access
Opening a container and selecting the persistent format use the storage
engine's declared row capability, forwarded by its lifecycle wrapper.
Do not probe by transaction or runtime protocol casts. The same decisions
must link on Embedded Swift and preserve native SQL selection and reopening.
Paged queries, graph walks and migration batches propagate cancellation
at their existing boundaries on both targets.

### Versioned graph neighborhoods and scalar selection indexes
The framework binds named graph scope before the first index scan. Directed
paths retain the identifier of each supporting record, including parallel edges.
Bound work before expanding the next level. A failed read has no partial result.

Declared ordered keys over scalar SQLite fields must produce searchable
physical paths for derived selections. Install on creation and allow a
trusted migration to prepare existing scopes. A revision-only access path
must also serve prefix queries ordered by stable identity.

Graph continuation is a local, immutable capability. A page can suspend only
within the same graph, predicate, direction, start and walk budget. It retains
the unresolved frontier and charges work across pages. Budget exhaustion is a
failure, not a successful end. The caller reauthorizes the scope on each use.
Check interruption before expanding a vertex and before returning a page.

### Checkpointed public SQL on native rows

The automatically selected relational layout remains authoritative throughout
a SQL block, including ANALYZE, savepoint rollback, release and abort. Reuse
the outer storage transaction for primary rows and all derived writes. Run
the semantic block and EXPLAIN suites on SQLite in both CI profiles, including
a committed read through the public model API. Do not switch to key storage
or exempt a model from automatic binding to satisfy a transaction test.
