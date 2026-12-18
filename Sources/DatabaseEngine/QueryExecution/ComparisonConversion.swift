// ComparisonConversion.swift
// DatabaseEngine - Conversion between FieldComparisonOperator and Expression

import DatabaseTypes
import DatabaseKit

// MARK: - FieldComparisonOperator → Expression

extension FieldComparisonOperator {
    /// Build a QueryIR Expression from this comparison operator, a column name, and a FieldValue.
    ///
    /// Maps all 12 FieldComparisonOperator cases to their QueryIR equivalents:
    /// - Simple comparisons (==, !=, <, <=, >, >=) → binary Expression
    /// - String operations (contains, hasPrefix, hasSuffix) → function calls
    /// - Set membership (in, notIn) → inList / notInList
    /// - Null checks (isNil, isNotNil) → isNull / isNotNull
    public func toExpression(
        column: String,
        value: FieldValue
    ) throws(LiteralConversionError) -> DatabaseKit.Expression {
        let col = DatabaseKit.Expression.column(ColumnRef(column: column))
        if self == .overlaps || self == .withinDistance {
            guard case .array(let parts) = value, parts.count == 2 else {
                throw .fieldValueConversionInvariantViolation
            }
            let lower = Expression.literal(.queryValue(.primitive(parts[0])))
            let upper = Expression.literal(.queryValue(.primitive(parts[1])))
            if self == .overlaps {
                return .function(FunctionCall(name: "interval_overlaps", arguments: [col, lower, upper]))
            }
            return .lessThanOrEqual(.function(FunctionCall(name: "great_circle_meters", arguments: [col, lower])), upper)
        }
        let lit = DatabaseKit.Expression.literal(try value.toLiteral())

        switch self {
        case .equal:
            return .equal(col, lit)
        case .notEqual:
            return .notEqual(col, lit)
        case .lessThan:
            return .lessThan(col, lit)
        case .lessThanOrEqual:
            return .lessThanOrEqual(col, lit)
        case .greaterThan:
            return .greaterThan(col, lit)
        case .greaterThanOrEqual:
            return .greaterThanOrEqual(col, lit)
        case .contains:
            return .function(FunctionCall(
                name: "CONTAINS",
                arguments: [col, lit]
            ))
        case .hasPrefix:
            return .function(FunctionCall(
                name: "STRSTARTS",
                arguments: [col, lit]
            ))
        case .hasSuffix:
            return .function(FunctionCall(
                name: "STRENDS",
                arguments: [col, lit]
            ))
        case .in:
            if case .array(let elements) = value {
                var values: [DatabaseKit.Expression] = []
                values.reserveCapacity(elements.count)
                for element in elements {
                    values.append(.literal(try element.toLiteral()))
                }
                return .inList(col, values: values)
            }
            return .inList(col, values: [lit])
        case .notIn:
            if case .array(let elements) = value {
                var values: [DatabaseKit.Expression] = []
                values.reserveCapacity(elements.count)
                for element in elements {
                    values.append(.literal(try element.toLiteral()))
                }
                return .notInList(
                    col,
                    values: values
                )
            }
            return .notInList(col, values: [lit])
        case .overlaps, .withinDistance: throw .fieldValueConversionInvariantViolation
        case .isNil:
            return .isNull(col)
        case .isNotNil:
            return .isNotNull(col)
        }
    }
}
