#if canImport(RelationStore)
import RelationStore
#endif

/// SQLite produces a membership bitset per fence. Only spatial searches
/// include distances. A fence contains at most 60 positions.
public struct WindowCoverage {
    public static let span = "SELECT coalesce(max(last-first),0) AS span FROM periods INDEXED BY widest_period"
    public let arguments: [String]
    public let statement: String

    public init(days: Range<Int>, group: String?, flag: Bool, bounds: [Double]?,
                center: (Double,Double)?, radius: Double?, lanes: [String], longestPeriod:Int? = nil) {
        var args = [String(days.lowerBound),String(days.upperBound-1)]
        func field(_ index:Int) -> String { "json_extract(items,'$[0]['||column1||'][\(index)]')" }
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
        var columns = ["CAST(coalesce(sum(1<<column1),0) AS TEXT)"]
        for name in lanes {
            args.append(name)
            columns.append("CAST(coalesce(sum(CASE WHEN "+field(1)+"=?"+String(args.count)+" THEN 1<<column1 ELSE 0 END),0) AS TEXT)")
        }
        if center != nil {
            columns.append("coalesce(group_concat(printf('%d:%!.17g',column1,"+distance+")),'')")
        }
        let slots = (0..<60).map { "("+String($0)+")" }.joined(separator:",")
        let fences = (0..<OrderedLeaves.batchWidth).map { "("+String($0)+")" }.joined(separator:",")
        let source = "SELECT json_extract(data,'$['||ix||'][0]') AS a,json_extract(data,'$['||ix||'][1]') AS b,jsonb_extract(data,'$['||ix||'][2]') AS items FROM window_pages CROSS JOIN (SELECT column1 AS ix FROM (VALUES"+fences+"))"
        let predicate = " FROM (VALUES"+slots+") WHERE column1<json_array_length(items,'$[0]') AND "+clauses.joined(separator:" AND ")
        let stats = "(SELECT json_array("+columns.joined(separator:",")+")"+predicate+")"
        var scores = stats
        if group == nil && !flag && bounds == nil && center == nil && radius == nil && !days.isEmpty
            && lanes.allSatisfy({ !$0.utf8.contains(34) && !$0.utf8.contains(92) && $0.utf8.allSatisfy { $0 >= 32 } }) {
            var masks = ["CAST((1<<json_extract(items,'$[4]'))-1 AS TEXT)"]
            for i in lanes.indices {
                let binding = String(args.count-lanes.count+i+1)
                masks.append("coalesce(json_extract(items,'$[5].'||json_quote(?"+binding+")),'0')")
            }
            scores = "CASE WHEN json_extract(items,'$[3]')=1 AND json_extract(items,'$[1]')<="+high+" AND json_extract(items,'$[2]')>="+low+" THEN json_array("+masks.joined(separator:",")+") ELSE "+stats+" END"
        }
        // A range seek proves absence. Overlapping candidates must still
        // pass the exact predicate, so never scan them twice here.
        let width = longestPeriod.map { String($0) } ?? "(SELECT span FROM ("+Self.span+"))"
        let available = "EXISTS(SELECT 1 FROM periods INDEXED BY active_periods WHERE first BETWEEN "+low+"-"+width+" AND "+high+")"
        statement = "SELECT a,b,"+scores+" AS json_scores FROM ("+source+") WHERE "+available+" AND a IS NOT NULL"
        arguments = args
    }

    public static func resolve(_ positions:[Int]) -> String {
        let ids = positions.map { "json_extract(items,'$[0]["+String($0)+"][0]')" }.joined(separator:",")
        return "SELECT json_array("+ids+") AS json_ids FROM window_leaves WHERE a=?1 AND b=?2"
    }
}
