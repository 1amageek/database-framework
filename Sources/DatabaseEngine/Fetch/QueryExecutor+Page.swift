import DatabaseKit
import DatabaseTypes
import StorageKit

extension QueryExecutor {
    public func page(size: Int, after cursor: QueryPageCursor? = nil, includeTotalCount: Bool = false)
        async throws -> QueryPage<T> {
        try await readPage(size: size, after: cursor, includeTotalCount: includeTotalCount,
            continuing: true, columns: []) { try $0.decode(as: T.self) }
    }

    func readPage<Output: Sendable>(
        size: Int, after cursor: QueryPageCursor?, includeTotalCount: Bool,
        continuing: Bool, columns: [FieldIdentity], sql: Bool = false, budget: ExecutionBudget = .init(),
        countOnly: Bool = false,
        transform: @escaping @Sendable (PersistedModel) throws -> Output
    ) async throws -> QueryPage<Output> {
        guard size > 0, size <= budget.maximumRows else { throw QueryPageError.invalidSize }
        guard !continuing || (query.fetchLimit == nil && query.fetchOffset == nil) else {
            throw QueryPageError.conflictingWindow
        }
        guard query.forcedIndex == nil else { throw QueryPageError.unsupportedSelection }
        if T.hasDynamicDirectory {
            guard let binding = query.partitionBinding else {
                throw DirectoryPathError.dynamicFieldsRequired(typeName: T.persistableType, fields: T.directoryFieldNames)
            }
            try binding.validate()
        }
        let definition = try query.toSelectQuery()
        try QueryStructuralValidator.validate(definition)
        let fingerprint = try QueryFingerprint.compute(for: query)
        let meter = DatabaseWorkMeter(budget: budget, monotonicClock: context.container.monotonicClock)
        let policy = try context.readPolicy()
        if let cursor {
            guard cursor.sql == sql, cursor.fingerprint == fingerprint, cursor.fields == columns,
                  cursor.generation == policy.schemaGeneration,
                  cursor.runtime == policy.schemaLease.executionRuntimeFingerprint,
                  cursor.authorization == policy.authorization else { throw QueryPageError.invalidCursor }
        }
        let order = query.sortDescriptors
        let ordering = order.isEmpty ? nil : order.map { $0.fieldName }
        try policy.authorizeList(entityName: T.persistableType, limit: size, offset: cursor?.offset, orderBy: ordering)
        if includeTotalCount {
            try policy.authorizeList(entityName: T.persistableType, limit: nil, offset: nil, orderBy: nil)
        }
        var fields = Set(columns.isEmpty ? T.allFields : columns.map { $0.name })
        for column in columns + order.map({ $0.field }) {
            guard T.fieldNumber(for: column.name) == column.number else { throw QueryPageError.invalidField(column) }
            fields.insert(column.name)
        }
        for predicate in query.predicates { try predicate.collectFields(into: &fields) }
        let required = fields
        try policy.authorizeFields(.init(fieldsByEntity: [T.persistableType: required]))
        return try await context.withTransaction(requiredAccess: .read, configuration: .readOnly) { transaction in
            let access = transaction.storageAccess
            let rowLayout = policy.entityRuntime(named: T.persistableType)?.rowLayout
            let version = rowLayout == nil && access.capabilities.readVersion ? try await access.getReadVersion() : nil
            if let cursor, (rowLayout == nil && cursor.position != version) || cursor.domain !== access.transactionDomain { throw QueryPageError.invalidCursor }
            let path = query.partitionBinding ?? DirectoryPath<T>()
            guard let store = try await context.container.readStore(for: T.self, path: path,
                readPolicy: policy, transaction: access) else {
                guard cursor == nil else { throw QueryPageError.invalidCursor }
                return QueryPage(items: [], totalCount: includeTotalCount ? 0 : nil, nextCursor: nil)
            }
            if let layout = rowLayout {
                guard !policy.requiresPerEntityReadAuthorization, query.forcedIndex == nil,
                      query.fetchOffset == nil, order.isEmpty || (order.count == 1 &&
                        order[0].fieldName == "id" && order[0].distance == nil && order[0].order == .ascending),
                      size < 4096 else { throw QueryPageError.unsupportedSelection }
                let rows = ScalarRows(layout, items: store.itemSubspace, transaction: access)
                let filters = try layout.filters(query.predicates)
                let selected = try columns.map(layout.column)
                guard let stamp = try await rows.revision() else {
                    guard cursor == nil else { throw QueryPageError.invalidCursor }
                    return QueryPage(items: [], totalCount: includeTotalCount ? 0 : nil, nextCursor: nil)
                }
                if let cursor, cursor.key != stamp { throw QueryPageError.invalidCursor }
                let page = try await rows.page(filters: filters, selected: selected, size: size, after: cursor,
                    continuing: continuing, includeTotalCount: includeTotalCount, countOnly: countOnly, meter: meter)
                var next: QueryPageCursor?
                if let last = page.last {
                    next = QueryPageCursor(sql: sql, fingerprint: fingerprint, fields: columns, position: 0,
                        domain: access.transactionDomain, generation: policy.schemaGeneration,
                        runtime: policy.schemaLease.executionRuntimeFingerprint, authorization: policy.authorization,
                        key: stamp, values: [.string(last)], offset: (cursor?.offset ?? 0) + page.items.count)
                }
                let output = try page.items.map(transform)
                try meter.checkpoint(at: .resultMaterialization)
                return QueryPage(items: output, totalCount: page.total, nextCursor: next)
            }
            let seek = order.isEmpty && !includeTotalCount ? cursor?.key : nil
            var retained = OrderedCandidates(order: order, meter: meter, capacity: size)
            var count: UInt64 = 0
            var remaining = 0
            try await store.consumePageCandidates(for: query, transaction: access,
                startingAfter: seek, workMeter: meter) { key, bytes, orderedByKey in
                try meter.consume(at: .storageRow)
                let reservation = try meter.reserveIntermediate(rows: 1, bytes: UInt64(bytes.count + key.count), at: .bindingCandidate)
                let model = try DataAccess.deserializePersistedModel(bytes, expectedEntity: T.persistableType)
                guard try query.predicates.allSatisfy({ try $0.matches(model, meter: meter, sql: sql) == true }) else { return true }
                try policy.authorizeGet(model, fields: required)
                count += 1
                let values = try order.map { descriptor in
                    guard let value = model.value(for: descriptor.field) else { throw QueryPageError.invalidField(descriptor.field) }
                    return value
                }
                if let cursor, try !retained.precedes(cursor.values, cursor.key, values, key) { return true }
                remaining += 1
                if orderedByKey && order.isEmpty && remaining > size {
                    return includeTotalCount
                }
                try retained.admit(OrderedCandidate(key: key, values: values, model: model, bytes: bytes, reservation: reservation))
                return !(orderedByKey && order.isEmpty && !continuing && remaining == size)
            }
            let rows = try retained.rows.sorted(by: retained.precedes)
            var next: QueryPageCursor?
            if continuing, remaining > size, let last = rows.last {
                guard let version else { throw QueryPageError.readPositionUnavailable }
                next = QueryPageCursor(sql: sql, fingerprint: fingerprint, fields: columns, position: version,
                    domain: access.transactionDomain, generation: policy.schemaGeneration,
                    runtime: policy.schemaLease.executionRuntimeFingerprint, authorization: policy.authorization,
                    key: last.key, values: last.values, offset: (cursor?.offset ?? 0) + rows.count)
            }
            try meter.recordOutputRows(UInt32(rows.count))
            let output = try rows.map { try transform($0.model) }
            try meter.checkpoint(at: .resultMaterialization)
            return QueryPage(items: output, totalCount: includeTotalCount ? count : nil, nextCursor: next)
        }
    }
}

private extension Predicate {
    func collectFields(into fields: inout Set<String>) throws {
        switch self {
        case .comparison(let comparison):
            guard T.fieldNumber(for: comparison.fieldName) == comparison.field.number else {
                throw QueryPageError.invalidField(comparison.field)
            }
            fields.insert(comparison.fieldName)
        case .and(let children), .or(let children):
            for child in children { try child.collectFields(into: &fields) }
        case .not(let child): try child.collectFields(into: &fields)
        case .true, .false: break
        }
    }

    func matches(_ model: PersistedModel, meter: DatabaseWorkMeter, sql: Bool) throws -> Bool? {
        try meter.consume(at: .filterEvaluation)
        switch self {
        case .comparison(let comparison):
            guard let value = model.value(for: comparison.field) else { throw QueryPageError.invalidField(comparison.field) }
            if sql && value.isNull && comparison.op != .isNil && comparison.op != .isNotNil { return nil }
            let result = try comparison.evaluate(value)
            if sql, comparison.op == .in, !result, case .array(let members) = comparison.value,
               members.contains(.null) { return nil }
            return result
        case .and(let children), .or(let children):
            let conjunction: Bool
            if case .and = self { conjunction = true } else { conjunction = false }
            var unknown = false
            for child in children {
                if let value = try child.matches(model, meter: meter, sql: sql) {
                    if value != conjunction { return value }
                } else { unknown = true }
            }
            return unknown ? nil : conjunction
        case .not(let child):
            guard let result = try child.matches(model, meter: meter, sql: sql) else { return nil }
            return !result
        case .true: return true
        case .false: return false
        }
    }
}
