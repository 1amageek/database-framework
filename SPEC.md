### Backend capability during container access
Opening a container and selecting the persistent format use the storage
engine's declared row capability, forwarded by its lifecycle wrapper.
Do not probe by transaction or runtime protocol casts. The same decisions
must link on Embedded Swift and preserve native SQL selection and reopening.
Paged queries, graph walks and migration batches propagate cancellation
at their existing boundaries on both targets.

### Versioned graph neighborhoods and covered selection
StorageKit owns transactionally maintained spatial blocks and conservative
containment tests. Unknown summaries require exact filtering. Rebuild spatial
metadata atomically, checking cardinality and membership before commit.
The framework binds named graph scope before the first index scan. Directed
paths retain the identifier of each supporting record, including parallel edges.
Bound work before expanding the next level. A failed read has no partial result.
A selection plan must bind one filter to its ordered slice, distinct total and
day counts. Use covering intervals on spatial and ordered indexes, including
multiple disjoint intervals. Never join each spatial hit to its period records
when spans are covered. Scalar and aggregate results remain in one read snapshot.
Test rollback, missing metadata, crossing longitude, omitted coordinates,
revision isolation, cycles and independently computed daily counts.

Declared ordered keys over scalar SQLite fields must produce searchable
physical paths for derived selections. Install on creation and allow a
trusted migration to prepare existing scopes. A revision-only access path
must also serve prefix queries ordered by stable identity.

Graph continuation is a local, immutable capability. A page can suspend only
within the same graph, predicate, direction, start and walk budget. It retains
the unresolved frontier and charges work across pages. Budget exhaustion is a
failure, not a successful end. The caller reauthorizes the scope on each use.
Check interruption before expanding a vertex and before returning a page.

## Weighted daily selection

Daily queries may replace covered members by frequencies only for a proven
contained block, exact filter and complete period tuple. Edge blocks, holes,
uncovered predicates and missing summaries use the exact selection. A member
contributes once per matching day, including when two occurrences overlap.
The ordered and spatial projections share the same weighted count operation.
The 50,000 uniform interval, mixed spatial fixture must use under 500,000 VM
steps for world and Japan daily selections with exact reference parity.

The 490-member mixed schedule must also benefit. The single-page daily statement
evaluates the selected interval projection once. Category fan-out must
not repeat candidate predicate evaluation. Compare all nonempty cells
against the relational oracle and require fewer than 300,000 VM steps for
the unfiltered month on the fixed December fixture. Preserve the read
limits on the deployed host.

### Collection queries and offline projection

The application supplies model paths, filters, order policy and requested
capacity. Framework resolves the immutable head, chooses the covering or
spatial plan, executes the bound reads and validates the complete page,
total, ordered documents, daily counts and dated continuation. Reject stale
or malformed requests, duplicate IDs, incorrect order, missing data and
truncated replies. No candidate scan or sorting in the caller. The embedded
adapter and SQL text stay behind a compiled module boundary.
For offline migration open a read-only snapshot shared by the collection and
its auxiliary relations. Project declared fields in key order, using bounded
seeks with bound scalar inputs. Reject malformed identifiers and partial
joins. Never create an absent source. Exercise snapshot isolation, malformed
reads, compound continuation and the hosted execution path.

## Hosted model access

Compile a deployment-scoped set of named reads and mutations from
application declarations through StorageKit. Resolve every name before
publication. Reject duplicate commands, unknown fields and invalid arity.
The driver executes each operation once inside the caller's synchronous
transaction and propagates errors. Schema installation is explicit.

### Hosted reads and contributions

The hosted catalog declares ordered membership and bounded inspection pages
as single operations. The contribution declaration pairs a counter update
with its associated flag union on the caller's synchronous transaction.
Neither operation may be registered in isolation on a declaration error.
Test prior-source retention, repeated observations and rollback.

Hosted snapshots declare their member relation, eligible scope, measures,
admissible cohorts, limits and result names. Rate parameters are bound at
execution. A snapshot contains only ranked members or an explicit error.
Maintenance operations delete bounded ordered pages within the host lease.

A hosted transaction invokes a fixed, checked command set generated from its
catalog. The binding count and identities belong to the build. Runtime input
cannot select a statement. Results and all references expire with the call.

### Hosted daily aggregation

The database groups categories as data. A 31-day request uses at most
31 daily accumulators independent of the number of requested categories
(1 through 16). Evaluate the interval source once, preserve day and requested
category order and omit zero cells. Test actual cells and SQLite aggregate
instructions, including filtered selections on the hosted execution path.

### Checkpointed public SQL on native rows

The automatically selected relational layout remains authoritative throughout
a SQL block, including ANALYZE, savepoint rollback, release and abort. Reuse
the outer storage transaction for primary rows and all derived writes. Run
the semantic block and EXPLAIN suites on SQLite in both CI profiles, including
a committed read through the public model API. Do not switch to key storage
or exempt a model from automatic binding to satisfy a transaction test.

For a revision whose maximum daily counters fit together in a signed
SQLite integer, sum the disjoint category fields once per day without a
temporary sort. Only the verified collection cardinality in the same
snapshot may bound each field. For an unknown or larger bound use exact
grouped counts, never truncate, overlap fields or round through REAL.
Compare both forms on overlapping ranges, empty groups, field boundaries,
arbitrary category order and weighted summaries. Recheck hosted physical
reads on the same 24 regions with cold and warm state.
