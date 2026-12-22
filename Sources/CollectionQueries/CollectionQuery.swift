import DatabaseTypes

/// A bounded query with a single membership definition for every result shape.
public struct CollectionQuery {
    private let plan: WindowCoverage
    private let size, limit, position: Int
    private typealias Failure = CollectionReader.Failure

    /// Chooses the covering access path inside the database execution boundary.
    public init(in source: CollectionReader, days: Range<Int>, group:String?, flag:Bool,
                bounds:[Double]?, center:(Double,Double)?, radius:Double?, lanes:[String],
                limit:Int, offset:Int, seed:UInt32?, labels:[String], includedGroups:[String]) throws {
        guard (1...30).contains(limit), (0...source.count).contains(offset), !days.isEmpty,
              bounds == nil || bounds?.count == 4, radius == nil || center != nil,
              lanes.count <= 16, seed == nil || !lanes.isEmpty, labels.count <= 16,
              includedGroups.count <= 16 else { throw Failure.invalidRequest }
        let geographic = center != nil || bounds != nil
        let query = geographic ? SpatialSelection.span : WindowCoverage.span
        let extent = try CollectionReader.single(CollectionReader.reusable(query))
        let width = try extent.number("span")
        let multiple = try extent.number("multiple")
        guard width >= 0, multiple == 0 || multiple == 1 else { throw Failure.incomplete }
        plan = WindowCoverage(days:days,group:group,flag:flag,bounds:bounds,center:center,radius:radius,
                              lanes:lanes,longestPeriod:width,limit:limit,offset:offset,seed:seed,
                              multiple:multiple == 1,labels:labels,includedGroups:includedGroups)
        self.size = source.count
        self.limit = limit
        self.position = offset
    }

    /// Returns a stable slice and its distinct total.
    public func page() throws -> (ids:[String],total:Int) {
        let rows = try CollectionReader.read(plan.statement,plan.arguments,maximum:limit)
        guard !rows.isEmpty || position == 0 else { throw Failure.invalidCursor }
        let total = try rows.first?.number("total") ?? 0
        guard total >= position, total <= size, rows.count == min(limit,total-position)
        else { throw Failure.incomplete }
        let ids = try rows.map { row in
            guard row.fields.count == 2, try row.number("total") == total else { throw Failure.incomplete }
            return try row.text("id")
        }
        guard !ids.contains(""), Set(ids).count == ids.count else { throw Failure.incomplete }
        return (ids,total)
    }

    /// Counts without transferring matching identifiers.
    public func count() throws -> Int {
        let row = try CollectionReader.single(plan.total,plan.filterArguments)
        let value = try row.number("total")
        guard (0...size).contains(value) else { throw Failure.incomplete }
        return value
    }

    /// Returns database aggregates, rejecting duplicate groups.
    public func dailyCounts(first:Int, groups:[String]) throws -> [Int:[String:Int]] {
        guard (1...16).contains(groups.count),
              let counts = plan.dailyCounts(first:first, lanes:groups, memberBound:size) else { throw Failure.invalidRequest }
        let rows = try CollectionReader.read(counts.statement,counts.arguments,maximum:31*groups.count)
        var result = [Int:[String:Int]]()
        for row in rows {
            let day = try row.number("d")
            let name = try row.text("category")
            let value = try row.number("total")
            guard result[day]?[name] == nil, (0...size).contains(value) else { throw Failure.incomplete }
            result[day,default:[:]][name] = value
        }
        return result
    }
}
