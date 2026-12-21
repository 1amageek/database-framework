import Foundation
import RelationStore

/// One offline migration read position shared by model and collection transfers.
public final class MigrationSnapshot {
    /// A field in a source record. Null and empty values remain distinct.
    public enum Value: Equatable, Sendable {
        case text(String), integer(Int64), real(Double), bytes(Data), null

        fileprivate var binding: RelationStore.Value {
            switch self {
            case .text(let value): .text(value)
            case .integer(let value): .integer(value)
            case .real(let value): .real(value)
            case .bytes(let value): .bytes(value)
            case .null: .null
            }
        }

        fileprivate init(_ value: RelationStore.Value) {
            switch value {
            case .text(let value): self = .text(value)
            case .integer(let value): self = .integer(value)
            case .real(let value): self = .real(value)
            case .bytes(let value): self = .bytes(value)
            case .null: self = .null
            }
        }
    }

    private let store: RelationStore

    /// Opens an existing file without acquiring write authority.
    public init(path: String) throws {
        store = try RelationStore(path: path, readOnly: true)
    }

    /// Returns the immutable collection at this same read position.
    public func collection() throws -> (selection: SelectionStore, head: SelectionRevision, format: Int) {
        let selection = SelectionStore(snapshot: store)
        let head = try selection.head()
        let values = try store.rows("SELECT format FROM collection_head", limit: 1)
        guard case .integer(let format) = values.first?.first, let number = Int(exactly: format)
        else { throw SelectionStore.Failure.corrupt }
        return (selection, head, number)
    }

    /// Limits a source name to a single unqualified field or relation.
    private func name(_ value: String) throws -> String {
        guard let first = value.utf8.first, !(48...57).contains(first), value.utf8.count <= 128,
              value.utf8.allSatisfy({ (65...90).contains($0) || (97...122).contains($0)
                  || (48...57).contains($0) || $0 == 95 })
        else { throw SelectionStore.Failure.invalidPage }
        return value
    }

    /// Returns the subset of declared optional relations present in the source.
    public func available(_ tables: [String]) throws -> Set<String> {
        guard (1...64).contains(tables.count) else { throw SelectionStore.Failure.invalidPage }
        let list = Array(repeating: "?", count: tables.count).joined(separator: ",")
        let rows = try store.rows("SELECT name FROM sqlite_schema WHERE type='table' AND name IN (" + list + ")",
                                  tables.map(RelationStore.Value.text), limit: tables.count)
        return try Set(rows.map { row in
            guard case .text(let table) = row.first else { throw SelectionStore.Failure.corrupt }
            return table
        })
    }

    /// Counts source records inside the snapshot.
    public func count(_ relation: String) throws -> Int64 {
        let table = try name(relation)
        let rows = try store.rows("SELECT count(*) FROM " + table, limit: 1)
        guard case .integer(let count) = rows.first?.first else { throw SelectionStore.Failure.corrupt }
        return count
    }

    /// An optional related record located by a constant scope and document fields.
    public struct Lookup {
        let relation: String
        let scope: (String, Value)
        let document: String
        let keys: [(String,String)]
        let fields: [String]

        public init(_ relation: String, matching scope: (String, Value), document: String,
                    keys: [(String,String)], fields: [String]) {
            self.relation = relation
            self.scope = scope
            self.document = document
            self.keys = keys
            self.fields = fields
        }
    }

    /// Projects a singleton or seeks past a complete, unique source key.
    public func page(_ relation: String, fields: [String], matching: [(String,Value)] = [],
                     orderedBy keys: [String] = [], after: [Value] = [],
                     including lookup: Lookup? = nil, limit: Int = 30) throws -> [[Value]] {
        guard (1...30).contains(limit), (1...64).contains(fields.count), keys.count <= 16,
              matching.count <= 16, !keys.isEmpty || limit == 1,
              after.isEmpty || (after.count == keys.count && !after.contains(.null))
        else { throw SelectionStore.Failure.invalidPage }
        let table = try name(relation)
        var columns = try fields.map { "s." + (try name($0)) }
        var from = table + " s"
        var bindings = [RelationStore.Value]()
        if let lookup {
            guard (1...16).contains(lookup.keys.count), (1...32).contains(lookup.fields.count)
            else { throw SelectionStore.Failure.invalidPage }
            columns += try lookup.fields.map { "r." + (try name($0)) }
            let other = try name(lookup.relation)
            let scope = try name(lookup.scope.0)
            let document = try name(lookup.document)
            from += " LEFT JOIN " + other + " r ON r." + scope + "=?"
            bindings.append(lookup.scope.1.binding)
            for (target, field) in lookup.keys {
                let key = try name(target)
                let component = try name(field)
                from += " AND r." + key + "=json_extract(s." + document + ",'$." + component + "')"
            }
        }
        var tests = try matching.map { "s." + (try name($0.0)) + " IS ?" }
        bindings += matching.map { $0.1.binding }
        let order = try keys.map { "s." + (try name($0)) }.joined(separator: ",")
        if !after.isEmpty {
            let positions = Array(repeating: "?", count: keys.count).joined(separator: ",")
            tests.append("(" + order + ")>(" + positions + ")")
            bindings += after.map(\.binding)
        }
        var query = "SELECT " + columns.joined(separator: ",") + " FROM " + from
        if !tests.isEmpty { query += " WHERE " + tests.joined(separator: " AND ") }
        if !order.isEmpty { query += " ORDER BY " + order + " LIMIT " + String(limit) }
        let rows = try store.rows(query, bindings, limit: limit)
        return rows.map { $0.map(Value.init) }
    }
}
