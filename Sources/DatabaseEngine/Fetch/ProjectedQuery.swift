import DatabaseKit
import DatabaseTypes

public struct ProjectedQuery<Model: Persistable, Output: Sendable>: Sendable {
    let source: QueryExecutor<Model>
    let columns: [FieldIdentity]
    let project: @Sendable (PersistedModel) throws -> Output

    public func limit(_ count: Int) -> Self {
        Self(source: source.limit(count), columns: columns, project: project)
    }

    public func execute() async throws -> [Output] {
        guard let limit = source.query.fetchLimit else {
            let models = try await source.execute()
            return try models.map { try project(PersistedModel($0)) }
        }
        try QueryResultWindow.validate(limit: limit, offset: source.query.fetchOffset)
        guard limit > 0 else { return [] }
        if source.query.fetchOffset != nil || source.query.forcedIndex != nil {
            let models = try await source.execute()
            return try models.map { try project(PersistedModel($0)) }
        }
        let page = try await source.readPage(size: limit, after: nil, includeTotalCount: false,
            continuing: false, columns: columns) { row in try project(row.model) }
        return page.items
    }

    public func page(size: Int, after cursor: QueryPageCursor? = nil, includeTotalCount: Bool = false)
        async throws -> QueryPage<Output> {
        try await source.readPage(size: size, after: cursor, includeTotalCount: includeTotalCount,
            continuing: true, columns: columns) { row in try project(row.model) }
    }
}

extension QueryExecutor {
    #if hasFeature(Embedded)
    // Swift 6.4.1 cannot specialize an escaping captured parameter pack on Embedded.
    public func select<Output: Sendable, A: FieldValueDecodable>(
        _ construct: @escaping @Sendable (A) throws -> Output,
        _ first: Field<T, A>
    ) -> ProjectedQuery<T, Output> {
        ProjectedQuery(source: self, columns: [first.identity]) { model in
            try construct(Self.decode(first, from: model))
        }
    }

    public func select<Output: Sendable, A: FieldValueDecodable, B: FieldValueDecodable>(
        _ construct: @escaping @Sendable (A, B) throws -> Output,
        _ first: Field<T, A>, _ second: Field<T, B>
    ) -> ProjectedQuery<T, Output> {
        ProjectedQuery(source: self, columns: [first.identity, second.identity]) { model in
            try construct(Self.decode(first, from: model), Self.decode(second, from: model))
        }
    }

    public func select<Output: Sendable, A: FieldValueDecodable, B: FieldValueDecodable, C: FieldValueDecodable>(
        _ construct: @escaping @Sendable (A, B, C) throws -> Output,
        _ first: Field<T, A>, _ second: Field<T, B>, _ third: Field<T, C>
    ) -> ProjectedQuery<T, Output> {
        ProjectedQuery(source: self, columns: [first.identity, second.identity, third.identity]) { model in
            try construct(Self.decode(first, from: model), Self.decode(second, from: model), Self.decode(third, from: model))
        }
    }

    public func select<Output: Sendable, A: FieldValueDecodable, B: FieldValueDecodable, C: FieldValueDecodable, D: FieldValueDecodable>(
        _ construct: @escaping @Sendable (A, B, C, D) throws -> Output,
        _ first: Field<T, A>, _ second: Field<T, B>, _ third: Field<T, C>, _ fourth: Field<T, D>
    ) -> ProjectedQuery<T, Output> {
        ProjectedQuery(source: self, columns: [first.identity, second.identity, third.identity, fourth.identity]) { model in
            try construct(Self.decode(first, from: model), Self.decode(second, from: model), Self.decode(third, from: model), Self.decode(fourth, from: model))
        }
    }
    #else
    public func select<Output: Sendable, each Value: FieldValueDecodable>(
        _ construct: @escaping @Sendable (repeat each Value) throws -> Output,
        _ fields: repeat Field<T, each Value>
    ) -> ProjectedQuery<T, Output> {
        var columns: [FieldIdentity] = []
        repeat columns.append((each fields).identity)
        return ProjectedQuery(source: self, columns: columns) { model in
            try construct(repeat Self.decode(each fields, from: model))
        }
    }

    #endif

    private static func decode<Value: FieldValueDecodable>(_ field: Field<T, Value>, from model: PersistedModel) throws -> Value {
        guard let value = model.value(for: field.identity) else { throw QueryPageError.invalidField(field.identity) }
        return try Value.decodeFieldValue(value, field: field.name)
    }
}
