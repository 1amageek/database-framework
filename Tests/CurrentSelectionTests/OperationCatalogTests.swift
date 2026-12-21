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

@Test func rankedRatesStandardizeSparseCohortsAndRejectInvalidCells() throws {
    let items = try HostedModel("items",[.text("id"),.text("untilDay")],key:["id"])
    let samples = try HostedModel("samples",[.text("entity"),.text("tag"),.text("period"),.text("segment"),
        .integer("n"),.integer("p"),.integer("r")],key:["entity","tag","period","segment"])
    var catalog = OperationCatalog()
    try catalog.registerRates("rank",members:items,through:"untilDay", observations:samples,
        member:"entity",policy:"tag",day:"period",cohort:"segment",allowed:["x","y"],
        trials:"n",primary:"p",secondary:"r",limit:4)
    let query = try #require(catalog.operations["rank"])
    let database = try RelationStore(path:":memory:")
    try database.perform(items.create().statement)
    try database.perform(samples.create().statement)
    try database.perform("INSERT INTO items VALUES ('a','2027-02-01'),('b','2027-02-01'),('c','2026-01-01')")
    try database.perform("""
        INSERT INTO samples VALUES ('a','k','2027-01-01','x',20,10,1),('b','k','2027-01-02','x',10,1,4),
        ('b','k','2027-01-02','y',50,50,50),('c','k','2027-01-02','x',50,50,50)
        """)
    let arguments:[RelationStore.Value] = [.text("2027-01-03"),.text("k"),.text("2027-01-01"),.text("2027-01-02"),
        .integer(1),.integer(10),.integer(20),.integer(2),.integer(10)]
    let ranked = try database.rows(query.statement,arguments,limit:4)
    #expect(ranked.count == 2)
    #expect(ranked.first?.first == .text("a"))
    #expect(ranked.last?.first == .text("b"))
    if case .real(let score) = ranked.first?.last {
        #expect(abs(score - 0.4) < 1e-10)
    } else { Issue.record("Missing weighted score") }
    try database.perform("UPDATE samples SET p=n+1 WHERE entity='b'")
    #expect(try database.rows(query.statement,arguments,limit:4).first?.first == .null)
}

@Test func transactionSlotsAreStableAndValidateArgumentCounts() throws {
    let model = try HostedModel("items",[.text("id")],key:["id"])
    var catalog = OperationCatalog()
    try catalog.register("lookup", model.fetch(matching:[.equal("id")]))
    try catalog.register("create", model.create())
    let commands = try catalog.transactionCommands()
    #expect(commands.map(\.name) == ["create","lookup"])
    #expect(commands.map(\.arity) == [0,1])
}
