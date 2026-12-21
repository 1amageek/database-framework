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
