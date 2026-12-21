import DatabaseKit
import DatabaseTypes
import StorageKit

/// Closed, scalar layout for a clean, isolated storage generation.
struct ScalarLayout: Sendable {
    let name: String
    let fields: [FieldSchema]
    let table: RelationPlan.Table
    let signature: String

    let isIndex: Bool
    let coversModel: Bool
    let indexes: [[Int]]

    static func selection(for runtime: EntityRuntimeRegistration, engine: any StorageEngine) throws -> ScalarLayout? {
        if let authority = runtime.rowLayout { return authority }
        guard engine.admitsSQLRows, !runtime.usesKeyedStorage else { return nil }
        do { return try ScalarLayout(runtime.entity, isIndex: true, orderedAccess: engine.directoryAccess.backend == .sqlite) }
        catch RelationPlan.Failure.unsupported { return nil }
    }

    init(_ entity: Schema.Entity, isIndex: Bool = false, orderedAccess: Bool = true) throws {
        self.isIndex = isIndex
        guard entity.identifierType == .string,
              isIndex || (entity.indexes.isEmpty && entity.relationships.isEmpty),
              let id = entity.fields.first(where: { $0.name == "id" }),
              id.type == .string, !id.isOptional else { throw RelationPlan.Failure.unsupported }
        let eligible = entity.fields.filter { field in
            guard field.name != "id", !field.isArray, !field.isOptional else { return false }
            switch field.type {
            case .string, .float64, .int32, .int64, .bool: return true
            default: return false
            }
        }
        let ordered = [id] + eligible.sorted { $0.fieldNumber < $1.fieldNumber }
        coversModel = ordered.count == entity.fields.count
        guard (isIndex || coversModel), ((isIndex ? 1 : 2)...32).contains(ordered.count) else {
            throw RelationPlan.Failure.unsupported
        }
        var columns: [RelationPlan.Column] = []
        for field in ordered {
            guard !field.isArray, !field.isOptional, field.fieldNumber > 0,
                  UInt32(exactly: field.fieldNumber) != nil else { throw RelationPlan.Failure.unsupported }
            switch field.type {
            case .string: columns.append(.text)
            case .float64: columns.append(.real)
            case .int32, .int64, .bool: columns.append(.integer)
            default: throw RelationPlan.Failure.unsupported
            }
        }
        var paths = [[Int]]()
        if orderedAccess && isIndex {
            for index in entity.indexes where index.type == .ordered {
                let keys = index.fieldIdentities
                let positions = keys.compactMap { key in
                    ordered.firstIndex { $0.fieldNumber == key.number && $0.name == key.name }
                }
                guard !positions.isEmpty, positions.count == keys.count, positions.first != 0 else { continue }
                // A predicate over the leading field must retain primary-key
                // order even when the remaining declared keys are unconstrained.
                for path in [[positions[0]],positions] where !paths.contains(path) { paths.append(path) }
            }
        }
        indexes = paths
        name = entity.name
        fields = ordered
        table = RelationPlan.Table(1, columns: columns)
        signature = (isIndex ? "selection-v1|" : "") + ordered.map { "\($0.fieldNumber):\($0.name.utf8.count):\($0.name):\($0.type.rawValue)" }.joined(separator: "|")
    }

    private func position(of identity: FieldIdentity) -> Int? {
        fields.firstIndex { $0.name == identity.name && $0.fieldNumber == identity.number }
    }

    func covers(_ projection: [FieldIdentity]) -> Bool {
        if projection.isEmpty { return coversModel }
        return projection.allSatisfy { position(of: $0) != nil }
    }

    func column(_ identity: FieldIdentity) throws -> Int {
        guard let index = position(of: identity) else { throw QueryPageError.unsupportedSelection }
        return index
    }

    func value(_ input: FieldValue, at index: Int) throws -> RelationPlan.Value {
        switch (fields[index].type, input) {
        case (.string, .string(let text)): return .text(text)
        case (.float64, .float64(let value)) where value.isFinite: return .real(value)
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
            case (.float64, .real(let number)) where number.isFinite: value = .float64(number)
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
