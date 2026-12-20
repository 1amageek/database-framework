/// SQLite produces a membership bitset per fence. Only spatial searches
/// include distances. A fence contains at most 60 positions.
public struct WindowCoverage {
    public let arguments: [String]
    public let statement: String

    public init(days: Range<Int>, group: String?, flag: Bool, bounds: [Double]?,
                center: (Double,Double)?, radius: Double?, lanes: [String]) {
        var args = [String(days.lowerBound),String(days.upperBound-1)]
        func field(_ index:Int) -> String { "json_extract(items,'$['||column1||'][\(index)]')" }
        let spatial = SelectionWindow.spatial(latitude:field(3),longitude:field(4),bounds:bounds,center:center,radius:radius,args:&args)
        var clauses = spatial.0
        let distance = spatial.1
        let low = "CAST(?1 AS INTEGER)", high = "CAST(?2 AS INTEGER)"
        clauses.append(field(5)+"<="+high+" AND "+field(6)+">="+low)
        clauses.append("("+field(7)+"=1 OR "+field(5)+">="+low+" OR "+field(6)+"<="+high+" OR EXISTS(SELECT 1 FROM periods WHERE id="+field(0)+" AND first<="+high+" AND last>="+low+"))")
        if days.isEmpty { clauses.append("0") }
        if let group {
            args.append(group)
            clauses.append(field(1)+"=?"+String(args.count))
        }
        if flag { clauses.append(field(2)+"=1") }
        var columns = ["a","b","CAST(sum(1<<column1) AS TEXT) AS hits"]
        for (n,name) in lanes.enumerated() {
            args.append(name)
            columns.append("CAST(sum(CASE WHEN "+field(1)+"=?"+String(args.count)+" THEN 1<<column1 ELSE 0 END) AS TEXT) AS g"+String(n))
        }
        if center != nil {
            columns.append("group_concat(printf('%d:%!.17g',column1,"+distance+")) AS distances")
        }
        let slots = (0..<60).map { "("+String($0)+")" }.joined(separator:",")
        statement = "SELECT "+columns.joined(separator:",")+" FROM window_leaves CROSS JOIN (VALUES"+slots +
            ") WHERE column1<json_array_length(items) AND "+clauses.joined(separator:" AND ")+" GROUP BY a,b ORDER BY a,b"
        arguments = args
    }

    public static func resolve(_ positions:[Int]) -> String {
        let ids = positions.map { "json_extract(items,'$["+String($0)+"][0]')" }.joined(separator:",")
        return "SELECT json_array("+ids+") AS json_ids FROM window_leaves WHERE a=?1 AND b=?2"
    }
}
