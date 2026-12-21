import Foundation
import RelationStore

public final class SelectionStore {
    public enum Failure: Error { case invalidMember, invalidPage, invalidChange, stale, corrupt }
    let database: RelationStore
    typealias Argument = BoundStatement.Parameter

    /// Opens an existing writable collection. Creation must be explicit.
    public init(path: String) throws {
        database = try RelationStore(path: path, create: path == ":memory:")
    }

    /// Starts a new collection before installation or an initial migration.
    public init(creating path: String) throws {
        guard !FileManager.default.fileExists(atPath: path) else { throw Failure.invalidChange }
        database = try RelationStore(path: path)
    }

    init(snapshot: RelationStore) { database = snapshot }

    public func install() throws {
        try database.write {
            for sql in SelectionRelations.schema + OrderedLeaves.tables + WindowIndex.schema + WindowIndex.spatialStorage + WindowIndex.triggers + OrderedLeaves.maintenance { try database.perform(sql) }
        }
    }

    static func encode<T: Encodable>(_ value: T) throws -> String {
        let encoder = JSONEncoder()
        encoder.outputFormatting = [.sortedKeys, .withoutEscapingSlashes]
        let data = try encoder.encode(value)
        return String(decoding: data, as: UTF8.self)
    }

    static func saveStatements(_ record: SelectionMember) throws -> [BoundStatement] {
        guard !record.id.isEmpty, !record.order.isEmpty, !record.group.isEmpty,
              !record.intervals.isEmpty, record.intervals.count <= 4096, record.terms.count <= 4096,
              Set(record.terms).count == record.terms.count, !record.terms.contains(""),
              (record.latitude == nil) == (record.longitude == nil),
              (-90...90).contains(record.latitude ?? 0), (-180...180).contains(record.longitude ?? 0)
        else { throw Failure.invalidMember }
        let periods = try encode(record.intervals.map { [$0.lowerBound,$0.upperBound] })
        let labels = try encode(record.terms)
        let id = Argument.text(record.id)
        let core: [Argument] = [id, .text(record.order), .text(record.group), .integer(record.flag ? 1 : 0),
                              record.latitude.map(Argument.real) ?? .null, record.longitude.map(Argument.real) ?? .null]
        let dates: [Argument] = [id,.text(periods)]
        let terms: [Argument] = [id,.text(labels)]
        guard let first = record.intervals.map(\.lowerBound).min(), let last = record.intervals.map(\.upperBound).max()
        else { throw Failure.invalidMember }
        // Match SQLite BINARY ordering in the snapshot import.
        let covered = try record.terms.filter(WindowCoverage.covers).map { try encode($0) + ":1" }
        let membership = "{" + covered.joined(separator: ",") + "}"
        let entry = BoundStatement(WindowIndex.update,[id] + core.dropFirst(2) + [.integer(Int64(first)),.integer(Int64(last)),.integer(Int64(record.intervals.count)),.text(periods),.text(membership)])
        return [entry] + zip(SelectionRelations.save, [core,dates,dates,terms,terms]).map { BoundStatement($0,$1) }
    }

    public func save(_ records: [SelectionMember], deleting ids: [String]) throws {
        guard try database.rows(SelectionRelations.head, limit: 1).isEmpty,
              Set(records.map(\.id) + ids).count == records.count + ids.count else { throw Failure.invalidChange }
        var statements = [BoundStatement(SelectionRelations.head, [], expecting: [])]
        for id in ids { statements.append(.init(SelectionRelations.remove,[.text(id)])) }
        for record in records { statements += try Self.saveStatements(record) }
        try database.execute(statements)
    }

    public func page(overlapping range: ClosedRange<Int>?, requiring terms: [String],
                     after cursor: (String,String)?, limit: Int) throws -> [String] {
        guard (1...30).contains(limit), terms.count <= 16 else { throw Failure.invalidPage }
        if range == nil && terms.isEmpty {
            let keys = try database.rows(OrderedLeaves.page(limit:limit),[.text(cursor?.0 ?? ""),.text(cursor?.1 ?? "")],limit: 1)
            let leaves = try keys.map {
                guard case .text(let packed) = $0.first else { throw Failure.corrupt }
                return packed
            }
            let rows = try OrderedLeaves.unpack(leaves,after: cursor,limit: limit)
            return rows.map { $0[0] }
        }
        var args: [RelationStore.Value] = []
        if let cursor { args += [.text(cursor.0),.text(cursor.1)] }
        if let range { args += [.integer(Int64(range.lowerBound)),.integer(Int64(range.upperBound))] }
        args += terms.map(RelationStore.Value.text)
        args.append(.integer(Int64(limit)))
        let sql = SelectionRelations.identifiers(continuing: cursor != nil, overlap: range != nil, labels: terms.count)
        let result = try database.rows(sql,args,limit: limit)
        return try result.map {
            guard case .text(let id) = $0.first else { throw Failure.corrupt }
            return id
        }
    }
}
