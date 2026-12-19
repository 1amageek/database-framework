import DatabaseKit
import DatabaseTypes

/// A typed query over one immutable generation. Unsupported expressions
/// fail during planning, before any index or record is read.
public struct IndexedSelection<Model: Persistable>: Sendable {
    let intervals: FieldIdentity
    let point: FieldIdentity
    let facets: FieldIdentity
    var range: Range<Int>?
    var terms: [String] = []
    var center: GeographicPoint?
    var radius: QueryDistance?
    var bounds: [Double]?

    fileprivate func `where`(_ predicate: Predicate<Model>) throws -> Self {
        guard case .comparison(let condition) = predicate,
              case .array(let operands) = condition.value, operands.count == 2 else {
            throw SelectionIndexError.unsupportedQuery
        }
        var result = self
        switch condition.op {
        case .overlaps:
            guard condition.field == intervals, range == nil, case .int32(let lower) = operands[0],
                  case .int32(let upper) = operands[1], lower <= upper, upper < Int32.max else {
                throw SelectionIndexError.unsupportedQuery
            }
            result.range = Int(lower)..<(Int(upper) + 1)
        case .withinDistance:
            guard condition.field == point, radius == nil, case .geographicPoint(let origin) = operands[0],
                  center == nil || center == origin, case .float64(let meters) = operands[1] else {
                throw SelectionIndexError.unsupportedQuery
            }
            result.center = origin
            result.radius = try QueryDistance.meters(meters)
        default: throw SelectionIndexError.unsupportedQuery
        }
        return result
    }

    fileprivate func orderBy(_ distance: DistanceExpression<Model>) throws -> Self {
        guard distance.field == point, center == nil || center == distance.center else {
            throw SelectionIndexError.unsupportedQuery
        }
        var result = self
        result.center = distance.center
        return result
    }

}

extension ImmutableSelectionIndex {
    /// Compile the same query used by a context into an immutable ID selection.
    /// Paging is applied to the final membership, never to input candidates.
    public func plan(_ query: Query<Model>, requiring terms: [String] = [],
                     within bounds: [Double]? = nil) throws -> IndexedSelection<Model> {
        guard query.fetchLimit == nil, query.fetchOffset == nil, query.forcedIndex == nil,
              query.partitionBinding == nil, query.cachePolicy == .server,
              query.executionWorkMeter == nil, query.executionStartAfterIdentifier == nil,
              query.executionStorageOffset == 0, !query.executionWindowIsPushed,
              query.sortDescriptors.count <= 1 else { throw SelectionIndexError.unsupportedQuery }
        var plan = IndexedSelection<Model>(intervals: intervals, point: point, facets: facets)
        for predicate in query.predicates { plan = try plan.where(predicate) }
        guard plan.range != nil else { throw SelectionIndexError.unsupportedQuery }
        if let sort = query.sortDescriptors.first {
            guard sort.order == .ascending, let distance = sort.distance else {
                throw SelectionIndexError.unsupportedQuery
            }
            plan = try plan.orderBy(distance)
        } else if plan.radius != nil {
            // A distance predicate alone must never silently reorder results.
            throw SelectionIndexError.unsupportedQuery
        }
        if let box = bounds {
            guard box.count == 4, (-180...180).contains(box[0]), (-180...180).contains(box[2]),
                  (-90...90).contains(box[1]), (-90...90).contains(box[3]), box[1] <= box[3]
            else { throw SelectionIndexError.unsupportedQuery }
            plan.bounds = box
        }
        plan.terms = terms
        return plan
    }
}
