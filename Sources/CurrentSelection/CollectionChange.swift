import Foundation
import RelationStore

public struct CollectionChange: Sendable, Encodable {
    public let source, target: SelectionRevision
    public let statements: [BoundStatement]

    public init(source: SelectionRevision, target: SelectionRevision, before: [CollectionItem], after: [CollectionItem]) throws {
        guard source.revision != target.revision, !source.revision.isEmpty, !target.revision.isEmpty,
              !target.receipt.isEmpty, source.size >= before.count, target.size >= after.count,
              source.size - before.count == target.size - after.count,
              Set(before.map(\.member.id)).count == before.count, Set(after.map(\.member.id)).count == after.count,
              !before.isEmpty || !after.isEmpty else { throw SelectionStore.Failure.invalidChange }
        self.source = source
        self.target = target
        let old = Dictionary(uniqueKeysWithValues: before.map { ($0.member.id,$0) })
        let new = Dictionary(uniqueKeysWithValues: after.map { ($0.member.id,$0) })
        var steps: [BoundStatement] = [.init(SelectionRelations.head, [], expecting: [source.bindings])]
        for id in Set(old.keys).union(new.keys).sorted() {
            let prior = old[id]
            let found: [[BoundStatement.Parameter]] = prior == nil ? [] : [[.text(id)]]
            steps.append(.init("SELECT id FROM members WHERE id=?", [.text(id)], expecting: found))
            guard let replacement = new[id] else {
                steps.append(.init(SelectionRelations.remove, [.text(id)]))
                continue
            }
            if prior?.member != replacement.member { steps += try SelectionStore.saveStatements(replacement.member) }
            let original = prior?.documents ?? [:]
            for key in Set(original.keys).union(replacement.documents.keys).sorted() {
                let current = original[key]
                let requested = replacement.documents[key]
                if current == requested { continue }
                guard !key.isEmpty, requested?.digest != current?.digest else { throw SelectionStore.Failure.invalidChange }
                let matches: [[BoundStatement.Parameter]] = current.map { [[.text($0.digest)]] } ?? []
                steps.append(.init("SELECT digest FROM payloads WHERE id=? AND name=?", [.text(id),.text(key)], expecting: matches))
                if let requested {
                    steps.append(.init(SelectionRelations.put, [.text(id),.text(key),.text(requested.digest),.text(requested.body)]))
                } else {
                    steps.append(.init(SelectionRelations.erase, [.text(id),.text(key)]))
                }
            }
            if original != replacement.documents {
                steps.append(.init("DELETE FROM document_groups WHERE id=?",[.text(id)]))
                steps.append(.init(WindowIndex.group,[.text(id)]))
            }
        }
        steps.append(.init(SelectionRelations.replaceHead, target.bindings + [.text(source.revision),.integer(Int64(source.size))], expecting: [[.text(target.revision)]]))
        statements = steps
    }
}

extension SelectionRevision {
    var bindings: [BoundStatement.Parameter] { [.text(revision),.integer(Int64(size)),.text(receipt)] }
}

extension SelectionStore {
    public func head() throws -> SelectionRevision {
        // A revision alone cannot qualify a catalog built without the geographic index.
        let sentinel = try database.rows("SELECT 1 FROM spatial_blocks WHERE north=91 AND east=181 AND fence=''",limit:1)
        guard sentinel == [[.integer(1)]] else { throw Failure.corrupt }
        let rows = try database.rows(SelectionRelations.head, limit: 1)
        guard let row = rows.first, case .text(let revision) = row[0], case .integer(let count) = row[1],
              case .text(let receipt) = row[2] else { throw Failure.corrupt }
        return SelectionRevision(revision: revision,receipt: receipt,size: Int(count))
    }

    @discardableResult public func apply(_ change: CollectionChange) throws -> Bool {
        let current = try head()
        if current == change.target { return false }
        guard current == change.source else { throw Failure.stale }
        try database.execute(change.statements)
        return true
    }

    public func item(_ id: String) throws -> CollectionItem? {
        let key: [RelationStore.Value] = [.text(id)]
        let core = try database.rows("SELECT ordering,category,flag,latitude,longitude FROM members WHERE id=?",key,limit: 1)
        guard let row = core.first else { return nil }
        guard case .text(let order) = row[0], case .text(let category) = row[1], case .integer(let flag) = row[2]
        else { throw Failure.corrupt }
        func coordinate(_ value: RelationStore.Value) throws -> Double? {
            if value == .null { return nil }
            guard case .real(let number) = value else { throw Failure.corrupt }
            return number
        }
        let periods = try database.rows("SELECT first,last FROM periods WHERE id=? ORDER BY ordinal",key,limit: 4096)
        let ranges = try periods.map { value -> ClosedRange<Int> in
            guard case .integer(let a) = value[0], case .integer(let b) = value[1], a <= b else { throw Failure.corrupt }
            return Int(a)...Int(b)
        }
        let labels = try database.rows("SELECT label FROM labels WHERE id=? ORDER BY label",key,limit: 4096)
        let terms = try labels.map { value in
            guard case .text(let term) = value[0] else { throw Failure.corrupt }
            return term
        }
        let member = try SelectionMember(id: id,order: order,group: category,flag: flag == 1,
            latitude: coordinate(row[3]), longitude: coordinate(row[4]), intervals: ranges, terms: terms)
        var documents = [String:CollectionItem.Payload]()
        for value in try database.rows(SelectionRelations.documents,key,limit: 4096) {
            guard case .text(let name) = value[0], case .text(let digest) = value[1],
                  case .text(let body) = value[2] else { throw Failure.corrupt }
            documents[name] = .init(digest: digest, body: body)
        }
        return CollectionItem(member: member,documents: documents)
    }
}
