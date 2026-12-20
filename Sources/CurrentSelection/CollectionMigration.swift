import Foundation
import RelationStore

extension SelectionStore {
    /// Import a sealed, checkpointed source into a fresh destination.
    /// Compare both directions before exposing the head. No source view,
    /// attachment or lookup remains on the normal read path.
    public func migrate(from source: URL, head: SelectionRevision, documents: [String:[String:CollectionItem.Payload]], grouping: [String] = []) throws {
        guard source.isFileURL, FileManager.default.fileExists(atPath: source.path),
              try !FileManager.default.fileExists(atPath: source.path + "-wal") ||
              (FileManager.default.attributesOfItem(atPath: source.path + "-wal")[.size] as? NSNumber)?.intValue == 0
        else { throw Failure.invalidChange }
        try database.perform("ATTACH DATABASE ? AS archived", [.text(source.path)])
        do {
            try database.write {
                for statement in SelectionRelations.schema { try database.perform(statement) }
                let parent = "archived.storagekit_relation_101"
                let projections = [
                    ("members","SELECT c1,c2,c3,c4,c5,c6 FROM "+parent+" WHERE scope=1"),
                    ("periods","SELECT m.c1,p.c1,p.c2,p.c3 FROM archived.storagekit_relation_102 p JOIN "+parent+" m ON m.scope=p.scope AND m.c0=p.c0 WHERE p.scope=1"),
                    ("labels","SELECT m.c1,p.c2,m.c2 FROM archived.storagekit_relation_103 p JOIN "+parent+" m ON m.scope=p.scope AND m.c0=p.c0 WHERE p.scope=1")
                ]
                for (name,query) in projections {
                    try database.perform("INSERT INTO "+name+" "+query)
                    let destination = "SELECT * FROM "+name
                    for (left,right) in [(query,destination),(destination,query)] {
                        let mismatch = try database.rows(left+" EXCEPT "+right+" LIMIT 1",limit: 1)
                        guard mismatch.isEmpty else { throw Failure.corrupt }
                    }
                }
                for (relation, table) in [(102,"periods"), (103,"labels")] {
                    let counts = try database.rows("SELECT (SELECT count(*) FROM archived.storagekit_relation_\(relation)) = (SELECT count(*) FROM \(table))",limit: 1)
                    guard counts == [[.integer(1)]] else { throw Failure.corrupt }
                }
                let count = try database.rows("SELECT count(*) FROM members",limit: 1)
                guard count == [[.integer(Int64(head.size))]] else { throw Failure.corrupt }
                for statement in OrderedLeaves.tables + WindowIndex.schema + [WindowIndex.importFacts] + WindowIndex.spatialStorage + WindowIndex.triggers + [OrderedLeaves.populate] + OrderedLeaves.maintenance {
                    try database.perform(statement)
                }
                for (id,values) in documents {
                    for (name,payload) in values {
                        try database.perform(SelectionRelations.put,[.text(id),.text(name),.text(payload.digest),.text(payload.body)])
                    }
                }
                if !grouping.isEmpty {
                    for key in grouping { try database.perform("INSERT INTO document_keys VALUES(?)",[.text(key)]) }
                    try database.perform("INSERT INTO document_groups SELECT id,json_group_object(name,json(body)) FROM payloads WHERE name IN (SELECT name FROM document_keys) GROUP BY id")
                }
                let errors = try database.rows("PRAGMA foreign_key_check",limit: 1)
                guard errors.isEmpty else { throw Failure.corrupt }
                try database.perform("INSERT INTO collection_head VALUES(1,?,?,?,2)",head.bindings.map(\.value))
            }
        } catch let failure {
            do { try database.perform("DETACH DATABASE archived") }
            catch { throw RelationStore.Failure.rollback(failure,error) }
            throw failure
        }
        try database.perform("DETACH DATABASE archived")
    }
}
