import DatabaseKit
import DatabaseTypes

extension DatabaseContext {
    public func query<Model: Persistable>(_ selection: Selection<Model>) -> SelectedRows<Model> {
        SelectedRows(context: self, selection: selection)
    }
}

/// Binds the single-table, typed subset without changing SQL UNKNOWN into false under NOT.
public struct SelectedRows<Model: Persistable>: Sendable {
    let context: DatabaseContext
    let selection: Selection<Model>

    public func page(size: Int, after cursor: QueryPageCursor? = nil, includeTotalCount: Bool = false,
                     budget: ExecutionBudget = .init())
        async throws -> QueryPage<QueryRow> {
        let statement = selection.definition
        try QueryStructuralValidator.validate(statement)
        guard statement.pagination == QueryPagination() else { throw QueryPageError.conflictingWindow }
        let base = TableRef(Model.persistableType).selectAll()
        guard statement == SelectQuery(projection: statement.projection, source: base.source,
            filter: statement.filter, orderBy: statement.orderBy) else { throw QueryPageError.unsupportedSelection }
        let fields: [FieldIdentity]
        if statement.projection == [.wildcard()] {
            fields = try Model.allFields.map { try identity(ColumnRef($0)) }
        } else {
            fields = try statement.projection.map { item in
                guard case .expression(.column(let column), nil) = item else { throw QueryPageError.unsupportedSelection }
                return try identity(column)
            }
        }
        guard !fields.isEmpty else { throw QueryPageError.unsupportedSelection }
        var query = Query<Model>()
        if let filter = statement.filter { query.predicates = [try predicate(filter)] }
        for sort in statement.orderBy ?? [] {
            let direction: SortOrder = sort.direction == .ascending ? .ascending : .descending
            switch sort.expression {
            case .column(let column) where sort.nulls == nil:
                query.sortDescriptors.append(SortDescriptor(field: try identity(column), order: direction))
            case .function(let function) where sort.nulls == .last:
                let distance = try distanceExpression(function)
                query.sortDescriptors.append(SortDescriptor(distance: distance, order: direction))
            default: throw QueryPageError.unsupportedSelection
            }
        }
        let source = QueryExecutor(context: context, query: query)
        return try await source.readPage(size: size, after: cursor, includeTotalCount: includeTotalCount,
            continuing: true, columns: fields, sql: true, budget: budget) { row in
            let values = try fields.map { field -> QueryValue in
                guard let value = row.value(for: field) else { throw QueryPageError.invalidField(field) }
                return .primitive(value)
            }
            return QueryRow(values: values)
        }
    }

    private func identity(_ column: ColumnRef) throws -> FieldIdentity {
        guard column.table == nil, let number = Model.fieldNumber(for: column.column), number > 0 else {
            throw QueryPageError.unsupportedSelection
        }
        return FieldIdentity(name: column.column, number: number)
    }

    private func distanceExpression(_ function: FunctionCall) throws -> DistanceExpression<Model> {
        guard function.name == "great_circle_meters", function.schema == nil,
              !function.distinct, !function.finalArrayIsVariadic, function.arguments.count == 2,
              case .column(let column) = function.arguments[0],
              case .literal(let literal) = function.arguments[1],
              case .geographicPoint(let origin) = try literal.toFieldValue(),
              try Model.fieldSchemas.contains(where: { $0.name == column.column && $0.type == .geographicPoint && !$0.isArray })
        else { throw QueryPageError.unsupportedSelection }
        let field = Field<Model, GeographicPoint>(identity: try identity(column), type: .geographicPoint)
        return field.distance(to: origin)
    }

    private func predicate(_ expression: Expression) throws -> Predicate<Model> {
        switch expression {
        case .not(let child): return .not(try predicate(child))
        case .and(let left, let right): return .and([try predicate(left), try predicate(right)])
        case .or(let left, let right): return .or([try predicate(left), try predicate(right)])
        case .function(let call) where call.name == "interval_overlaps":
            guard call.schema == nil, !call.distinct, !call.finalArrayIsVariadic, call.arguments.count == 3,
                  case .column(let column) = call.arguments[0], case .literal(let first) = call.arguments[1],
                  case .literal(let last) = call.arguments[2] else { throw QueryPageError.unsupportedSelection }
            let limits = try [first.toFieldValue(), last.toFieldValue()]
            return .comparison(FieldComparison(field: try identity(column), op: .overlaps, value: .array(limits)))
        case .lessThanOrEqual(.function(let call), .literal(let literal)):
            guard case .float64(let meters) = try literal.toFieldValue() else { throw QueryPageError.unsupportedSelection }
            return try distanceExpression(call) <= .meters(meters)
        default:
            guard let value = try expression.toPredicate(for: Model.self) else { throw QueryPageError.unsupportedSelection }
            return value
        }
    }
}
