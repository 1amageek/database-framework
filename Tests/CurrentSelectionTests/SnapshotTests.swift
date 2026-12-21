import CurrentSelection
import Foundation
import Testing

@Test func openingMissingMigrationInputDoesNotCreateIt() throws {
    let path = FileManager.default.temporaryDirectory.appending(path: UUID().uuidString).path
    defer {
        if FileManager.default.fileExists(atPath: path) {
            do { try FileManager.default.removeItem(atPath: path) } catch { Issue.record(error) }
        }
    }
    #expect(throws: (any Error).self) { _ = try SelectionStore(path: path).head() }
    #expect(!FileManager.default.fileExists(atPath: path))
}

@Test func compoundMigrationPagesRetainKeysAndRejectExpressions() throws {
    let file = FileManager.default.temporaryDirectory.appending(path: UUID().uuidString)
    defer { do { try FileManager.default.removeItem(at: file) } catch { Issue.record(error) } }
    let store = try SelectionStore(creating: file.path)
    try store.install()
    let rows = try (0...35).map { i in
        try SelectionMember(id: String(i), order: "a", group: "g", flag: false, latitude: nil,
                            longitude: nil, intervals: [1...4], terms: ["x"])
    }
    try store.save(rows, deleting: [])
    let source = try MigrationSnapshot(path: file.path)
    let fields = ["ordering", "id"]
    let first = try source.page("members", fields: fields, orderedBy: fields)
    let last = try #require(first.last)
    let next = try source.page("members", fields: fields, orderedBy: fields, after: last)
    #expect(first.count == 30 && next.count == 6)
    #expect(!next.contains(last))
    #expect(try source.count("members") == 36)
    #expect(throws: SelectionStore.Failure.self) {
        try source.page("members", fields: ["id, (SELECT 1)"], orderedBy: fields)
    }
}
