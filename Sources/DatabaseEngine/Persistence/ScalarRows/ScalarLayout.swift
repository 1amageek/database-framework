import DatabaseKit
import DatabaseTypes
import StorageKit

/// Closed, scalar layout for a clean, isolated storage generation.
struct ScalarLayout: Sendable {
    let name: String
    let fields: [FieldSchema]
    let table: RelationPlan.Table
    let signature: String

    init(_ entity: Schema.Entity) throws {
        for component in entity.directoryComponents {
            guard case .staticPath = component else { throw RelationPlan.Failure.unsupported }
        }
        guard entity.identifierType == .string, entity.indexes.isEmpty,
              entity.relationships.isEmpty, (2...32).contains(entity.fields.count),
              let id = entity.fields.first(where: { $0.name == "id" }),
              id.type == .string, !id.isOptional else { throw RelationPlan.Failure.unsupported }
        let ordered = [id] + entity.fields.filter { $0.name != "id" }.sorted { $0.fieldNumber < $1.fieldNumber }
        var columns: [RelationPlan.Column] = []
        for field in ordered {
            guard !field.isArray, !field.isOptional, field.fieldNumber > 0,
                  UInt32(exactly: field.fieldNumber) != nil else { throw RelationPlan.Failure.unsupported }
            switch field.type {
            case .string: columns.append(.text)
            case .int32, .int64, .bool: columns.append(.integer)
            default: throw RelationPlan.Failure.unsupported
            }
        }
        name = entity.name
        fields = ordered
        table = RelationPlan.Table(1, columns: columns)
        signature = ordered.map { "\($0.fieldNumber):\($0.name.utf8.count):\($0.name):\($0.type.rawValue)" }.joined(separator: "|")
    }

    func column(_ identity: FieldIdentity) throws -> Int {
        guard let index = fields.firstIndex(where: {
            $0.name == identity.name && $0.fieldNumber == identity.number
        }) else { throw QueryPageError.invalidField(identity) }
        return index
    }

    func value(_ input: FieldValue, at index: Int) throws -> RelationPlan.Value {
        switch (fields[index].type, input) {
        case (.string, .string(let text)): return .text(text)
        case (.int64, .int64(let number)): return .integer(number)
        case (.int32, .int32(let number)): return .integer(Int64(number))
        case (.bool, .bool(let flag)): return .integer(flag ? 1 : 0)
        default: throw RelationPlan.Failure.unsupported
        }
    }

    func decode(_ row: [RelationPlan.Value], columns: [Int]) throws -> PersistedModel {
        guard row.count == columns.count else { throw RelationPlan.Failure.corrupt }
        var values = [PersistableField]()
        for (number, raw) in zip(columns, row) {
            let field = fields[number]
            let value: FieldValue
            switch (field.type, raw) {
            case (.string, .text(let text)): value = .string(text)
            case (.int64, .integer(let integer)): value = .int64(integer)
            case (.int32, .integer(let integer)):
                guard let exact = Int32(exactly: integer) else { throw RelationPlan.Failure.corrupt }
                value = .int32(exact)
            case (.bool, .integer(let bit)) where bit == 0 || bit == 1: value = .bool(bit == 1)
            default: throw RelationPlan.Failure.corrupt
            }
            values.append(try PersistableField(number: UInt32(field.fieldNumber), name: field.name, value: value))
        }
        return try PersistedModel(entity: name, fields: values)
    }

    func filters<Model: Persistable>(_ conditions: [Predicate<Model>]) throws -> [RelationPlan.Filter] {
        var result: [RelationPlan.Filter] = []
        for condition in conditions {
            switch condition {
            case .and(let children): result += try filters(children)
            case .comparison(let comparison):
                let index = try column(comparison.field)
                let operation: RelationPlan.Comparison
                switch comparison.op {
                case .equal: operation = .equal
                case .lessThan: operation = .less
                case .lessThanOrEqual: operation = .atMost
                case .greaterThan: operation = .greater
                case .greaterThanOrEqual: operation = .atLeast
                default: throw QueryPageError.unsupportedSelection
                }
                let operand = try value(comparison.value, at: index)
                result.append(.init(index, operation, operand))
            default: throw QueryPageError.unsupportedSelection
            }
        }
        return result
    }
}
