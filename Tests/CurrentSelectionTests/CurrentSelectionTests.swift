import RelationStore
import CurrentSelection
import Foundation
import Testing

@Test func revisionDoesNotChangeOrderKeysOrReader() throws {
    let store = try SelectionStore(path: ":memory:")
    try store.install()
    let entry = SelectionMember(id: "a", order: "2", group: "g", flag: true, latitude: 1, longitude: 2,
                                intervals: [2...3, 6...8], terms: ["t"])
    try store.save([entry], deleting: [])
    #expect(try store.page(overlapping: 4...5, requiring: ["t"], after: nil, limit: 30).isEmpty)
    #expect(try store.page(overlapping: 3...8, requiring: ["t"], after: nil, limit: 30) == ["a"])
    let other = SelectionMember(id: "b", order: "1", group: "g", flag: false, latitude: nil, longitude: nil,
                                intervals: [3...7], terms: ["t"])
    try store.save([other], deleting: [])
    #expect(try store.page(overlapping: 3...5, requiring: ["t"], after: ("1","b"), limit: 30) == ["a"])
    try store.save([], deleting: ["a"])
    #expect(try store.page(overlapping: 3...8, requiring: ["t"], after: nil, limit: 30) == ["b"])
}

@Test func cutoverChecksMembershipAndRestoresEveryDependentValue() throws {
    let path = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
    let source = path.appendingPathExtension("source")
    defer {
        for file in [path,source] {
            do { try FileManager.default.removeItem(at: file) }
            catch { Issue.record(error) }
        }
    }
    let db = try RelationStore(path: source.path)
    try db.perform("CREATE TABLE storagekit_relation_101(scope,c0,c1,c2,c3,c4,c5,c6)")
    try db.perform("CREATE TABLE storagekit_relation_102(scope,c0,c1,c2,c3)")
    try db.perform("CREATE TABLE storagekit_relation_103(scope,c0,c1,c2)")
    try db.perform("INSERT INTO storagekit_relation_101 VALUES(1,0,'a','1','g',0,NULL,NULL)")
    try db.perform("INSERT INTO storagekit_relation_102 VALUES(1,0,0,1,3)")
    try db.perform("INSERT INTO storagekit_relation_103 VALUES(1,0,0,'north')")
    let store = try SelectionStore(creating: path.path)
    let a = SelectionRevision(revision: "a",receipt: "first",size: 1)
    let b = SelectionRevision(revision: "b",receipt: "second",size: 1)
    try store.migrate(from: source,head: a, documents: ["a":["ja":.init(digest: "1",body: "{}")]])
    let original = try #require(try store.item("a"))
    let moved = SelectionMember(id: "a", order: "2", group: "g", flag: true, latitude: 1, longitude: 2,
                                intervals: [4...5], terms: ["south"])
    let invalid = CollectionItem(member: moved,documents: ["ja":.init(digest: "2",body: "{")])
    let broken = try CollectionChange(source: a,target: b,before: [original],after: [invalid])
    #expect(throws: RelationStore.Failure.self) { try store.apply(broken) }
    #expect(try store.item("a") == original)
    #expect(try store.head() == a)
    let changed = CollectionItem(member: moved,documents: ["en":.init(digest: "3",body: "{}")])
    let forward = try CollectionChange(source: a,target: b,before: [original],after: [changed])
    #expect(try store.apply(forward))
    let reopened = try SelectionStore(path: path.path)
    #expect(try !reopened.apply(forward))
    #expect(try reopened.item("a") == changed)
    #expect(try reopened.page(overlapping: 1...3, requiring: ["north"],after: nil,limit: 30).isEmpty)
    let inverse = try CollectionChange(source: b,target: a,before: [changed],after: [original])
    #expect(try reopened.apply(inverse))
    #expect(try reopened.item("a") == original)
    #expect(try reopened.head() == a)
}
