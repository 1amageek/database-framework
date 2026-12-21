import CurrentSelection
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
