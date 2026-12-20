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

@Test func rareLabelsAndExpiredPeriodsStartAtTheSelectiveIndex() throws {
    let db = try RelationStore(path: ":memory:")
    for statement in SelectionRelations.schema { try db.perform(statement) }
    try db.perform("WITH RECURSIVE r(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM r WHERE i<50000) INSERT INTO members SELECT printf('%07d',i),printf('%07d',i),'g',1,NULL,NULL FROM r")
    try db.perform("INSERT INTO labels SELECT id,CASE WHEN id='0050000' THEN 'rare' WHEN id>='0049969' THEN 'tail' ELSE 'all' END, ordering FROM members")
    try db.perform("INSERT INTO periods SELECT id,0,CAST(id AS INTEGER),CAST(id AS INTEGER) FROM members")
    for (label,period,values,expected) in [
        (1,false,[RelationStore.Value.text("tail"),.integer(30)],(49969...49998).map { "00" + String($0) }),
        (0,true,[.integer(25000),.integer(25000),.integer(30)],["0025000"]),
        (1,false,[RelationStore.Value.text("rare"),.integer(30)],["0050000"]),
        (0,true,[.integer(50001),.integer(50002),.integer(30)],[])
    ] {
        let query = SelectionRelations.identifiers(continuing: false,overlap: period,labels: label)
        let plan = try db.rows("EXPLAIN QUERY PLAN " + query,values,limit: 50)
        let rows = try db.rows(query,values,limit: 30)
        #expect(rows.map { $0[0] } == expected.map(RelationStore.Value.text))
        if label == 1 { #expect(!String(describing: plan).contains("SCAN m")) }
        if period { #expect(String(describing: plan).contains("widest_period")) }
        #expect(String(describing: plan).contains(period ? "active_periods" : "matching_labels"))
    }
}
