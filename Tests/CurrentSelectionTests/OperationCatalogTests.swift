import CurrentSelection
import RelationStore
import Testing

@Test func databaseCatalogRejectsAmbiguousBindings() throws {
    let model = try HostedModel("profiles", [.text("id"), .text("name")], key: ["id"])
    var catalog = OperationCatalog()
    try catalog.register("resolve", model.fetch(["name"], matching: [.equal("id")]))
    #expect(throws: OperationCatalog.Failure.self) { try catalog.register("resolve", model.remove([.equal("id")])) }
    #expect(throws: OperationCatalog.Failure.self) { try catalog.validate("missing", arguments: 1) }
    #expect(throws: OperationCatalog.Failure.self) { try catalog.validate("resolve", arguments: 0) }
    try catalog.validate("resolve", arguments: 1)
}


@Test func contributionsRetainFirstSourceAndAccumulateOnce() throws {
    let flags = try HostedModel("visits",[.text("user"),.text("channel"),.integer("flags")],key:["user"])
    let totals = try HostedModel("totals",[.text("channel"),.integer("views"),.integer("reads")],key:["channel"])
    var catalog = OperationCatalog()
    try catalog.registerContributions("visit", state:flags, flags:"flags", retain:"channel", totals:totals,
        counters:[("views",1,0),("reads",1,6)])
    let db = try RelationStore(path:":memory:")
    try db.perform(flags.create().statement)
    try db.perform(totals.create().statement)
    let increment = try #require(catalog.operations["visitContribution"])
    let merge = try #require(catalog.operations["visitState"])
    for bit in [2,1,2,4] {
        let channel = bit == 1 ? "later" : "first"
        let input:[RelationStore.Value] = [.text("id"),.text(channel),.integer(Int64(bit))]
        try db.perform(increment.statement,input)
        try db.perform(merge.statement,input)
    }
    #expect(throws:RelationStore.Failure.self) {
        try db.write {
            try db.perform(increment.statement,[.text("other"),.text("first"),.integer(1)])
            try db.perform(merge.statement,[])
        }
    }
    let rows = try db.rows("SELECT * FROM totals",limit:2)
    #expect(rows == [[.text("first"),.integer(1),.integer(1)]])
    #expect(throws:OperationCatalog.Failure.self) {
        try catalog.registerContributions("visit",state:flags,flags:"flags",retain:"channel",totals:totals,counters:[("views",1,0),("reads",1,6)])
    }
}
