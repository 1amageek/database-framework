import DatabaseKit
import DatabaseTypes
import StorageKit

struct ScalarRows: Sendable {
    let layout: ScalarLayout
    private let scope: String
    private let lifetime: String
    let initialRevision: ByteString?
    private let revisionKey: ByteString
    let transaction: any TransactionAccess

    init(_ layout: ScalarLayout, items: Subspace, transaction: any TransactionAccess) async throws {
        self.layout = layout
        self.transaction = transaction
        // Metadata must stay outside the entity range consumed by index backfills.
        revisionKey = items.subspace(Int64(-1), "row-revision", layout.name, layout.signature).prefix
        // Prefix reuse after a directory reset must not resurrect detached rows.
        initialRevision = try await transaction.getValue(for: revisionKey, snapshot: false)
        if let initialRevision {
            guard initialRevision.count == 72 else { throw RelationPlan.Failure.corrupt }
            lifetime = String(decoding: initialRevision.prefix(36), as: UTF8.self)
        } else {
            var random = SystemRandomNumberGenerator()
            lifetime = DatabaseTypes.UUID(high: random.next(), low: random.next()).description
        }
        let prefix = items.subspace(layout.name).prefix
        self.scope = prefix.map { String($0, radix: 16) }.joined(separator: ".") + "|rows|" + lifetime + "|" + layout.signature
    }

    /// A missing secondary generation is only empty if its owner is empty.
    /// Never initialize a partial index from the first edit of an older store.
    func validateCoverage(in items: Subspace) async throws {
        guard layout.isIndex, initialRevision == nil else { return }
        let (begin, end) = items.subspace(layout.name).range()
        let owners = try await TransactionRangeCollection.collect(using: transaction,
            from: KeySelector.firstGreaterOrEqual(begin), to: KeySelector.firstGreaterOrEqual(end),
            limit: 1, reverse: false, snapshot: false, streamingMode: .iterator)
        guard owners.isEmpty else { throw QueryPageError.unsupportedSelection }
    }

    static func maintainSelection(for runtime: EntityRuntimeRegistration, engine: any StorageEngine,
                                  items: Subspace, transaction: any TransactionAccess,
                                  identifier: Tuple, model: PersistedModel?) async throws {
        guard let layout = try ScalarLayout.selection(for: runtime, engine: engine), layout.isIndex else { return }
        let rows = try await ScalarRows(layout, items: items, transaction: transaction)
        try await rows.validateCoverage(in: items)
        if let model {
            if rows.initialRevision == nil { _ = try await rows.existing(identifier, creating: true) }
            try await rows.write(model, replacing: true)
        } else if rows.initialRevision != nil {
            try await rows.remove(identifier)
        }
    }

    func revision() async throws -> ByteString? {
        try await transaction.getValue(for: revisionKey, snapshot: false)
    }

    private func advanceRevision() throws {
        var random = SystemRandomNumberGenerator()
        let nonce = DatabaseTypes.UUID(high: random.next(), low: random.next())
        try transaction.setValue(ByteString(utf8: lifetime + nonce.description), for: revisionKey)
    }

    @discardableResult
    func execute(_ action: RelationPlan.Action, filters: [RelationPlan.Filter] = [],
                 offset: Int = 0, sorting: [RelationPlan.Sort] = [], after: [RelationPlan.Value]? = nil, work: RelationWork? = nil, refreshStatistics: Bool = false) async throws -> [[RelationPlan.Value]] {
        try await transaction.executeRelation(.init(scope: scope, table: layout.table, action: action, filters: filters, offset: offset, sorting: sorting, after:after, work: work, isDerivedIndex: layout.isIndex, refreshStatistics: refreshStatistics))
    }

    func existing(_ id: Tuple, creating: Bool = false) async throws -> PersistedModel? {
        if try await revision() == nil {
            guard creating else { return nil }
            try await execute(.create(unique: [], indexes: layout.indexes))
            try advanceRevision()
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
    func page(filters: [RelationPlan.Filter], selected: [Int], sorting: [(Int,Bool)], size: Int,
              after cursor: QueryPageCursor?, offset: Int, continuing: Bool, includeTotalCount: Bool, countOnly: Bool, meter: DatabaseWorkMeter)
    async throws -> (items: [PersistedModel], total: UInt64?, last: [FieldValue]?) {
        var total: UInt64?
        let seek = try cursor.map { position in
            guard position.values.count == sorting.count else { throw QueryPageError.invalidCursor }
            return try zip(position.values,sorting).map { try layout.value($0.0,at:$0.1.0) }
        }
        let order = sorting.map { RelationPlan.Sort($0.0,descending:$0.1) }
        if includeTotalCount {
            let counts = try await meter.withRelationWork(at: .aggregateInput) { work in
                try await execute(.count, filters: filters, work: work)
            }
            guard counts.count == 1, counts[0].count == 1, case .integer(let count) = counts[0][0],
                  count >= 0 else { throw RelationPlan.Failure.corrupt }
            total = UInt64(count)
        }
        if countOnly { return ([], total, nil) }
        let fields = selected.isEmpty ? Array(layout.fields.indices) : Set(selected + sorting.map { $0.0 }).sorted()
        let rows = try await meter.withRelationWork(at: .storageRow) { work in
            try await execute(.select(fields: fields, limit: size + (continuing ? 1 : 0)), filters: filters, offset: offset, sorting: order, after: seek, work: work)
        }
        try meter.recordOutputRows(UInt32(min(size, rows.count)))
        let items = try rows.prefix(size).map { try layout.decode($0, columns: fields) }
        var last: [FieldValue]?
        if rows.count > size {
            guard let item = items.last else { throw RelationPlan.Failure.corrupt }
            last = try sorting.map { index,_ in
                guard let value = item.value(forFieldNamed:layout.fields[index].name) else {
                    throw RelationPlan.Failure.corrupt
                }
                return value
            }
        }
        return (items, total, last)
    }
}

extension ScalarRows {
    /// The SQL catalog reader has its own authorization and retention budget.
    /// Ordinary Selection.page bypasses this catalog materialization entirely.
    func catalogRows(runtime: EntityRuntimeRegistration, policy: DatabaseReadPolicy,
                     fields: Set<String>?, limit: Int, offset: Int, after: ByteString?,
                     meter: DatabaseWorkMeter) async throws -> DatabaseRetainedPersistedModels {
        var result = try DatabaseRetainedArrayBuilder<DatabaseRetainedPersistedModels.Entry?>(
            workMeter: meter, stage: .storageRow,
            layout: try DatabaseRetainedArrayLayout.forElement(DatabaseRetainedPersistedModels.Entry?.self))
        guard initialRevision != nil else {
            return try DatabaseRetainedPersistedModels(buffer: result.finish())
        }
        var filters: [RelationPlan.Filter] = []
        if let after {
            let tuple = try Tuple(packed: after)
            guard case .string(let key) = try tuple.value(at: 0) else { throw RelationPlan.Failure.invalid }
            filters = [.init(0,.greater,.text(key))]
        }
        let columns = Array(layout.fields.indices)
        var remaining = limit
        var skip = offset
        repeat {
            let requested = min(remaining, 256)
            let conditions = filters
            let start = skip
            let page = try await meter.withRelationWork(at: .storageRow) { work in
                try await transaction.executeRelation(.init(scope:scope,table:layout.table,
                    action:.select(fields:columns,limit:requested),filters:conditions,offset:start,work:work))
            }
            for row in page {
                let model = try layout.decode(row,columns:columns)
                try policy.authorizeGet(model,fields:fields)
                let retained = try DatabaseRetainedStoredModel.admit(model,runtime:runtime,workMeter:meter)
                let admission = try result.prepareAppend(footprint:DatabaseIntermediateFootprint(rows:1),at:.storageRow)
                result.append(retained.makeEntry(),using:admission)
            }
            if page.count < requested { break }
            guard case .text(let key) = page.last?.first else { throw RelationPlan.Failure.corrupt }
            filters = [.init(0,.greater,.text(key))]
            remaining -= page.count
            skip = 0
        } while remaining > 0
        return try DatabaseRetainedPersistedModels(buffer: result.finish())
    }
}
