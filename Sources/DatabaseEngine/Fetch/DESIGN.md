# Model Fetch

## Purpose and Scope

Owns model fetch descriptions, typed field evaluation and scalar access
selection within DatabaseEngine. Parent: [Engine](../DESIGN.md). Children: none.
N00 separates pure predicate declarations from their existing runtime meaning.

## Responsibilities and Boundaries

Query<T> and QueryExecutor<T> retain existing fetch options, partition bindings,
context references and execution entry points. FieldComparison.evaluate reads
the generated model adapter and owns model comparison behavior. Scalar access
selection consumes the same operator cases; N00 changes their declaration owner.
Schema authority, transaction/resource admission and storage lifecycle remain
with Engine Core and its execution contracts. No Client dependency is introduced.

## Related Designs

| Design | Relationship | Contract Used | Summary | Cautions |
|---|---|---|---|---|
| [Engine](../DESIGN.md) | parent | Execution composition | Owns the module boundary | Keep authority and budgets in existing execution |
| [Kit Fluent](../../../../database-kit/Sources/DatabaseKit/Query/Fluent/DESIGN.md) | depends on | Predicate, FieldComparison, FieldComparisonOperator | Owns pure field/value declarations | Canonical SQL lowering has distinct NULL semantics |
| [Core](../Core/DESIGN.md) | depends on | Container/context lifetime | Supplies admitted model access | No raw-engine bypass |

## Architecture

```text
Kit Predicate / FieldComparison -> Query<T> -> existing context fetch
                                    |
                                    +-> scalar access selection
model generated field adapter -> FieldComparison.evaluate -> model predicate result
```

## Contracts and Invariants

N00 preserves the model evaluator body exactly. Missing fields and encoding
failures remain typed errors. Existing null, ordering, membership and string
comparison behavior is retained. Kit Selection lowers canonical SQL instead;
its NOT/NULL behavior must not be substituted for model fetch evaluation.
The model operator is FieldComparisonOperator, distinct from SQL comparisons.

## State, Ownership, and Lifecycle

Fetch descriptions are value-local/COW configuration. Executors retain their
existing context; resource and execution state remain owned by Core. Moving
predicate declarations introduces no shared mutable state or target branch.

## Verification and Change Impact

[ValueAccessLayerTests](../../../Tests/DatabaseEngineTests/ValueAccessLayerTests.swift)
verifies generated field access, model comparison failures and sorting.
[LiteralConversionTests](../../../Tests/DatabaseEngineTests/LiteralConversionTests.swift)
verifies the existing model/IR bridge and SQL residual predicates.
[QueryConnectionTests](../../../Tests/SQLiteTests/QueryConnectionTests.swift)
compares new typed construction with SQL through real SQLite, including NULL
negation, while retaining authority, budgets, rollback, restart and close tests.
Changes to declaration representation require Kit and these consumers to be
rechecked; execution policy changes remain owned by their Engine contracts.

## Bounded ranked selection

Retain the best requested rows only after testing all required conditions.
A candidate limit is valid only if omitted candidates cannot affect the answer.
Use the same ordering for ranking and continuation, with identity as final key.
Reject pagination combined with explicit limits or offsets. Bind a continuation
to its authorized read and reject changes. Counts include all matching records
and require separate admission. Keep construction of projected values local.
Preserve existing SQL and model NULL rules. Validate with descending priorities,
ties, disjoint intervals, missing points, invalid continuation and stale reads.

An ordered membership indexes nonnegative positions in one immutable ordering.
Disjoint groups preserve caller order across groups. Decode only complete,
nonzero, unique words, maintain exact cardinality, and skip whole groups or
words before enumerating a bounded page. Geographic pruning must bound the
great-circle metric from below, including cells across the antimeridian.

Swift 6.4.1 Embedded crashes during IR generation when specializing an
escaping projection over a captured parameter pack. Provide checked overloads
for one through four fields there. Unsupported arities must fail to compile.
Keep the same Sendable values, decoding, column validation and execution on
both paths. Check specialization with an invoked two-column constructor.
