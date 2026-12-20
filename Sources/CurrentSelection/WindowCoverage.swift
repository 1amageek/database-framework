#if canImport(RelationStore)
import RelationStore
#endif

/// The SQL engine owns candidate membership, order and pagination.
public struct WindowCoverage {
    public static let span = "SELECT coalesce(max(last-first),0) AS span,EXISTS(SELECT 1 FROM window_pages WHERE page>0) AS multiple FROM periods INDEXED BY widest_period"
    public let arguments: [String]
    public let statement: String

    public init(days: Range<Int>, group: String?, flag: Bool, bounds: [Double]?,
                center: (Double,Double)?, radius: Double?, lanes: [String], longestPeriod:Int? = nil,
                limit: Int = 30, offset: Int = 0, seed: UInt32? = nil, multiple:Bool? = nil) {
        if center != nil || bounds != nil || radius != nil {
            let query = SpatialSelection(days:days,group:group,flag:flag,bounds:bounds,center:center,radius:radius)
            if let seed {
                (statement,arguments) = query.rotatedPage(seed:seed,lanes:lanes,limit:limit)
            } else {
                statement = query.page(limit:limit,offset:offset,single:multiple == false)
                arguments = query.arguments
            }
            return
        }
        var args = [String(days.lowerBound),String(days.upperBound-1)]
        func field(_ index:Int) -> String { "json_extract(items,'$[0]['||pos||'][\(index)]')" }
        let low = "CAST(?1 AS INTEGER)", high = "CAST(?2 AS INTEGER)"
        var clauses = ["pos<json_array_length(items,'$[0]')"]
        if let group {
            args.append(group)
            clauses.append(field(1)+"=?"+String(args.count))
        }
        if flag { clauses.append(field(2)+"=1") }
        clauses.append(field(5)+"<="+high+" AND "+field(6)+">="+low)
        clauses.append("("+field(7)+"=1 OR "+field(5)+">="+low+" OR "+field(6)+"<="+high+" OR EXISTS(SELECT 1 FROM periods WHERE id="+field(0)+" AND first<="+high+" AND last>="+low+"))")
        let width = longestPeriod.map { String($0) } ?? "(SELECT span FROM ("+Self.span+"))"
        let available = days.isEmpty ? "0" : multiple == false ? "1" : "EXISTS(SELECT 1 FROM periods INDEXED BY active_periods WHERE first BETWEEN "+low+"-"+width+" AND "+high+")"
        let predicate = clauses.joined(separator:" AND ")
        let source = Self.orderedSource(multiple)
        let facts = "SELECT "+field(0)+" AS id,"+field(1)+" AS category,0 AS km,a,b,pos FROM ("+source+") CROSS JOIN "+OrderedLeaves.windowPositions+" WHERE "+available+" AND "+predicate
        let take = String(max(0,limit))
        let skip = String(max(0,offset))
        let positions = Self.indices(max(1,min(30,limit)), "i")
        if let seed, !lanes.isEmpty && center == nil {
            statement = Self.rotated(facts,seed:seed,lanes:lanes,limit:take,args:&args)
        } else if multiple != false {
            let packed = " FROM ("+OrderedLeaves.windows+") CROSS JOIN "+OrderedLeaves.windowPositions+" WHERE "+predicate
            let statistics: String
            if group == nil && !flag {
                statistics = """
                SELECT coalesce(sum(CASE WHEN json_extract(items,'$[3]')=1
                    AND json_extract(items,'$[1]')<=\(high) AND json_extract(items,'$[2]')>=\(low)
                  THEN json_extract(items,'$[4]') ELSE (
                    SELECT count(*) FROM \(OrderedLeaves.windowPositions) WHERE \(predicate)
                  ) END),0) AS total FROM (\(OrderedLeaves.windows))
                """
            } else {
                statistics = "SELECT count(*) AS total"+packed
            }
            let slice = " LIMIT "+take+" OFFSET "+skip
            let head = "(SELECT jsonb_group_array(id) FROM (SELECT id FROM ("+facts+")"+slice+"))"
            statement = """
            SELECT json_extract(ids,'$['||i||']') AS id,total FROM (
              SELECT total,\(head) AS ids FROM (
                \(statistics) LIMIT CASE WHEN \(available) THEN 1 ELSE 0 END
              ) WHERE total>\(skip) LIMIT -1 OFFSET 0
            ) CROSS JOIN \(positions) WHERE i<\(take) AND i<total-\(skip)
            """
        } else {
            statement = "SELECT json_extract(ids,'$['||(i+"+skip+")||']') AS id,total FROM (SELECT jsonb_group_array(id) AS ids,count(*) AS total FROM ("+facts+")) CROSS JOIN "+positions+" WHERE i<total-"+skip
        }
        arguments = args
    }

    static func indices(_ count:Int,_ name:String) -> String {
        let values = (0..<count).map { "("+String($0)+")" }.joined(separator:",")
        return "(SELECT column1 AS "+name+" FROM (VALUES "+values+"))"
    }

    // A single batch can be ordered by its at most twelve upper keys.
    // Larger collections stream the existing ordered fence index.
    private static func orderedSource(_ multiple:Bool?) -> String {
        let stream = "SELECT a,b,jsonb(items) AS items FROM window_leaves ORDER BY a,b LIMIT -1 OFFSET 0"
        if multiple != false { return stream }
        let width = OrderedLeaves.batchWidth
        let rank = """
        (SELECT count(*) FROM \(indices(width,"j"))
          WHERE (json_extract(data,'$['||j||'][0]'),json_extract(data,'$['||j||'][1]'))
              < (json_extract(data,'$['||ix||'][0]'),json_extract(data,'$['||ix||'][1]')))
        """
        return """
        SELECT fence AS a,fence AS b,jsonb_extract(ordered,'$."'||fence||'"') AS items FROM (
          SELECT jsonb_group_object(CAST(\(rank) AS TEXT),jsonb_extract(data,'$['||ix||'][2]')) AS ordered,count(*) AS n
          FROM window_pages CROSS JOIN \(indices(width,"ix"))
          WHERE page=0
            AND json_type(data,'$['||ix||']')='array'
        ) CROSS JOIN \(indices(width,"fence")) WHERE fence<n
        """
    }

    static func pageIndex(_ facts:String,offset:String,limit:String) -> String {
        let natural = "jsonb_group_array(id) AS keys,jsonb_group_array(ordering) AS orders,count(*) AS total"
        // Small sets stay in a bounded SQL value. For extensive searches use
        // SQLite's sorter. Skip pairwise ranking only for verified tie order.
        // Distances lie in [0, pi * 6371]. The fixed width scientific
        // notation preserves binary64 round trips. Slice bytes, avoiding a
        // JSON path walk from the beginning for every comparison.
        let slots = 600
        let x = "CAST(substr(dist,x*24+1,24) AS REAL)"
        let y = "CAST(substr(dist,y*24+1,24) AS REAL)"
        return """
        SELECT total,0 AS base,CASE
          WHEN total=1 OR (lo=hi AND total<=\(slots) AND NOT EXISTS(
            SELECT 1 FROM \(indices(slots,"x")) WHERE x>0 AND x<total AND
              (json_extract(orders,'$['||(x-1)||']'),json_extract(keys,'$['||(x-1)||']')) >
              (json_extract(orders,'$['||x||']'),json_extract(keys,'$['||x||']'))
          )) THEN (SELECT jsonb_group_array(json_extract(keys,'$['||(i+\(offset))||']'))
            FROM \(indices(30,"i")) WHERE i<\(limit) AND i<total-\(offset))
          WHEN total<=\(slots) THEN (
            SELECT jsonb_group_array(json_extract(selected,'$."'||(i+\(offset))||'"'))
            FROM (
              SELECT jsonb_group_object(CAST((
                SELECT count(*) FROM (SELECT 1 FROM \(indices(slots,"y")) WHERE y<total
                  AND (\(y),json_extract(orders,'$['||y||']'),json_extract(keys,'$['||y||']'))
                      <(\(x),json_extract(orders,'$['||x||']'),json_extract(keys,'$['||x||']')) LIMIT \(limit)+\(offset))
              ) AS TEXT),json_extract(keys,'$['||x||']')) AS selected
              FROM \(indices(slots,"x")) WHERE x<total
            ) CROSS JOIN \(indices(30,"i")) WHERE i<\(limit) AND i<total-\(offset)
          )
          ELSE (SELECT jsonb_group_array(json_extract(keys,'$['||k||']')) FROM (
            SELECT key AS k,CAST(substr(dist,key*24+1,24) AS REAL) AS distance,json_extract(orders,'$['||key||']') AS ord FROM json_each(keys) ORDER BY distance,ord,value LIMIT \(limit) OFFSET \(offset)
          ))
        END AS ids FROM (SELECT \(natural),CAST(group_concat(printf('%!24.17e',km),'') AS BLOB) AS dist,min(km) AS lo,max(km) AS hi FROM (\(facts))) LIMIT -1 OFFSET 0
        """
    }

    private static func rotated(_ facts:String,seed:UInt32,lanes:[String],limit:String,args:inout [String]) -> String {
        var arrays = [String]()
        for lane in lanes {
            args.append(lane)
            arrays.append("jsonb_group_array(id) FILTER(WHERE category=?"+String(args.count)+")")
        }
        // Interleave the original and rotated positions. Keep each position
        // only on its first occurrence, including wraparound.
        let start = "(\(seed)%n)"
        let original = "(step/2)"
        let rotated = "((step/2+"+start+")%n)"
        let sequence = """
        SELECT jsonb_group_array(json_extract(members,'$['||(CASE WHEN step%2=0 THEN \(original) ELSE \(rotated) END)||']'))
        FROM \(indices(60,"step"))
        WHERE step<2*min(n,\(limit)) AND CASE WHEN step%2=0 THEN \(original)<=(\(original)+n-\(start))%n
          ELSE \(rotated)>\(original) END
        """
        return """
        SELECT json_extract(queues,'$['||lane||']['||turn||']') AS id,total FROM (
          SELECT (SELECT jsonb_group_array((\(sequence))) FROM (
            SELECT jsonb_extract(groups,'$['||idx||']') AS members,json_array_length(groups,'$['||idx||']') AS n
            FROM \(indices(lanes.count,"idx"))
          )) AS queues,total
          FROM (SELECT jsonb_array(\(arrays.joined(separator:","))) AS groups,count(*) AS total FROM (\(facts))) LIMIT -1 OFFSET 0
        ) CROSS JOIN \(indices(30,"turn")) CROSS JOIN \(indices(lanes.count,"lane"))
        WHERE id IS NOT NULL LIMIT \(limit)
        """
    }
}
