import DatabaseKit
import DatabaseTypes
import StorageKit

struct ScalarRows: Sendable {
    let layout: ScalarLayout
    let scope: String
    private let revisionKey: ByteString
    let transaction: any TransactionAccess

    init(_ layout: ScalarLayout, items: Subspace, transaction: any TransactionAccess) {
        self.layout = layout
        self.transaction = transaction
        revisionKey = items.subspace(layout.name, "row-revision", layout.signature).prefix
        let prefix = items.subspace(layout.name).prefix
        self.scope = prefix.map { String($0, radix: 16) }.joined(separator: ".") + "|rows|" + layout.signature
    }

    func revision() async throws -> ByteString? {
        try await transaction.getValue(for: revisionKey, snapshot: false)
    }

    private func advanceRevision() throws {
        var random = SystemRandomNumberGenerator()
        let nonce = DatabaseTypes.UUID(high: random.next(), low: random.next())
        try transaction.setValue(ByteString(utf8: nonce.description), for: revisionKey)
    }

    @discardableResult
    func execute(_ action: RelationPlan.Action, filters: [RelationPlan.Filter] = [],
                 work: RelationWork? = nil) async throws -> [[RelationPlan.Value]] {
        try await transaction.executeRelation(.init(scope: scope, table: layout.table, action: action, filters: filters, work: work))
    }

    func existing(_ id: Tuple, creating: Bool = false) async throws -> PersistedModel? {
        if try await revision() == nil {
            guard creating else { return nil }
            try await execute(.create(unique: [], indexes: []))
            return nil
        }
        guard case .string(let key) = try id.value(at: 0) else { throw RelationPlan.Failure.invalid }
        let columns = Array(layout.fields.indices)
        let rows = try await execute(.select(fields: columns, limit: 1), filters: [.init(0, .equal, .text(key))])
        guard let row = rows.first else { return nil }
        return try layout.decode(row, columns: columns)
    }

    func write(_ model: PersistedModel, replacing: Bool) async throws {
        var values: [RelationPlan.Value] = []
        for (index, field) in layout.fields.enumerated() {
            guard let raw = model.value(forFieldNamed: field.name) else { throw RelationPlan.Failure.invalid }
            values.append(try layout.value(raw, at: index))
        }
        try await execute(replacing ? .replace(values) : .insert(values))
        try advanceRevision()
    }

    func remove(_ id: Tuple) async throws {
        guard case .string(let key) = try id.value(at: 0) else { throw RelationPlan.Failure.invalid }
        try await execute(.remove(key))
        try advanceRevision()
    }
}

extension ScalarRows {
    func page(filters: [RelationPlan.Filter], selected: [Int], size: Int,
              after cursor: QueryPageCursor?, continuing: Bool, includeTotalCount: Bool, countOnly: Bool, meter: DatabaseWorkMeter)
    async throws -> (items: [PersistedModel], total: UInt64?, last: String?) {
        var total: UInt64?
        var conditions = filters
        if let cursor {
            guard cursor.values.count == 1, case .string(let id) = cursor.values[0] else {
                throw QueryPageError.invalidCursor
            }
            conditions.append(.init(0, .greater, .text(id)))
        }
        if includeTotalCount {
            let counts = try await meter.withRelationWork(at: .aggregateInput) { work in
                try await execute(.count, filters: filters, work: work)
            }
            guard counts.count == 1, counts[0].count == 1, case .integer(let count) = counts[0][0],
                  count >= 0 else { throw RelationPlan.Failure.corrupt }
            total = UInt64(count)
        }
        if countOnly { return ([], total, nil) }
        let fields = selected.isEmpty ? Array(layout.fields.indices) : Set(selected + [0]).sorted()
        let predicates = conditions
        let rows = try await meter.withRelationWork(at: .storageRow) { work in
            try await execute(.select(fields: fields, limit: size + (continuing ? 1 : 0)), filters: predicates, work: work)
        }
        try meter.recordOutputRows(UInt32(min(size, rows.count)))
        let items = try rows.prefix(size).map { try layout.decode($0, columns: fields) }
        var last: String?
        if rows.count > size {
            guard case .text(let id) = rows[size - 1][0] else { throw RelationPlan.Failure.corrupt }
            last = id
        }
        return (items, total, last)
    }
}
