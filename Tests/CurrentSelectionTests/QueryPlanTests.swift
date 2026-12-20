import CurrentSelection
import RelationStore
import Testing

@Test func orderedSeeksUseOnlyTheCurrentIndex() throws {
    let store = try RelationStore(path: ":memory:")
    for statement in SelectionRelations.schema { try store.perform(statement) }
    try store.perform("INSERT INTO members VALUES('k','1','g',1,NULL,NULL)")
    let sql = SelectionRelations.identifiers(continuing: true, overlap: false, labels: 0)
    let bindings: [RelationStore.Value] = [.text("1"),.text("a"),.integer(30)]
    let result = try store.rows(sql, bindings, limit: 30)
    #expect(result == [[.text("k"),.text("1")]])
    let plan = try store.rows("EXPLAIN QUERY PLAN " + sql, bindings, limit: 10)
    #expect(plan.count == 1)
    #expect(String(describing: plan).contains("SEARCH m USING COVERING INDEX ordered_members"))
}
