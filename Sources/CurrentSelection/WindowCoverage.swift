#if canImport(RelationStore)
import RelationStore
#endif

/// The SQL engine owns candidate membership, order and pagination.
public struct WindowCoverage {
    // Short text labels and compact namespace keys fit in a covering leaf.
    // Longer free text remains on the ordinary posting index.
    static var compactLabel: String {
        "instr(label,char(0))=0 AND instr(label,char(34))=0 AND instr(label,char(92))=0 AND (length(label)<=16 OR (length(label)<=32 AND label NOT GLOB '*[^a-z:_-]*'))"
    }
    public static func covers(_ label: String) -> Bool {
        if label.utf8.contains(0) || label.utf8.contains(34) || label.utf8.contains(92) { return false }
        return label.unicodeScalars.count <= 16 || (label.utf8.count <= 32 && label.utf8.allSatisfy {
            (97...122).contains($0) || $0 == 58 || $0 == 95 || $0 == 45
        })
    }

    static func overlaps(_ spans: String, _ parts: String, _ id: String, _ low: String, _ high: String) -> String {
        """
        CASE WHEN \(parts)<=32 THEN EXISTS(
          SELECT 1 FROM \(indices(32,"part")) WHERE part<\(parts)
          AND json_extract(\(spans),'$['||part||'][0]')<=\(high)
          AND json_extract(\(spans),'$['||part||'][1]')>=\(low)
        ) ELSE EXISTS(SELECT 1 FROM periods p WHERE p.id=\(id) AND p.first<=\(high) AND p.last>=\(low)) END
        """
    }

    // Use two bounded digit ranges. Empty suffixes skip the entire inner
    // loop, including for a 600-point block represented by one frequency.
    static func intervals(source: String, capacity: Int, exact: String) -> String {
        let width = capacity > 60 ? 24 : 8
        let groups = indices((capacity + width - 1) / width, "section")
        let slots = indices(width,"unit")
        func field(_ n: Int) -> String { "json_extract(data,'$['||pos||'][\(n)]')" }
        return """
        SELECT CASE WHEN fast=0 THEN \(field(0)) END AS id,
               CASE WHEN fast THEN \(field(0)) ELSE \(field(1)) END AS category,
               CASE WHEN fast THEN \(field(1)) ELSE \(field(5)) END AS lo,
               CASE WHEN fast THEN \(field(2)) ELSE \(field(6)) END AS hi,
               CASE WHEN fast THEN 1 ELSE \(field(7)) END AS parts,
               CASE WHEN fast=0 THEN \(field(8)) END AS spans,
               CASE WHEN fast THEN \(field(3)) ELSE 1 END AS weight
        FROM (SELECT data,fast,section*\(width)+unit AS pos
              FROM (\(source) LIMIT -1 OFFSET 0)
              CROSS JOIN \(groups) CROSS JOIN \(slots)
              WHERE section*\(width)<json_array_length(data)
                AND section*\(width)+unit<json_array_length(data)) point
        WHERE lo<=CAST(?2 AS INTEGER) AND hi>=CAST(?1 AS INTEGER)
          AND (fast OR (\(exact) AND (parts=1 OR lo>=CAST(?1 AS INTEGER) OR hi<=CAST(?2 AS INTEGER)
               OR \(overlaps("spans","parts",field(0),"CAST(?1 AS INTEGER)","CAST(?2 AS INTEGER)")))))
        """
    }

    /// Matching intervals used for grouped daily counts.
    private let projection: String
    public private(set) var total: String
    public static let span = "SELECT coalesce(max(last-first),0) AS span,EXISTS(SELECT 1 FROM window_pages WHERE page>0) AS multiple FROM periods INDEXED BY widest_period"
    public let filterArguments: [String]
    public let arguments: [String]
    public let statement: String

    public init(days: Range<Int>, group: String?, flag: Bool, bounds: [Double]?,
                center: (Double,Double)?, radius: Double?, lanes: [String], longestPeriod:Int? = nil,
                limit: Int = 30, offset: Int = 0, seed: UInt32? = nil, multiple:Bool? = nil, labels:[String] = [], includedGroups:[String] = []) {
        if center != nil || bounds != nil || radius != nil {
            let query = SpatialSelection(days:days,group:group,flag:flag,bounds:bounds,center:center,radius:radius,labels:labels,includedGroups:includedGroups)
            filterArguments = query.arguments
            projection = query.intervals
            total = query.total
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
            let slots = [args.count] + includedGroups.map { value in args.append(value); return args.count }
            clauses.append(field(1)+" IN ("+slots.map { "?"+String($0) }.joined(separator:",")+")")
        }
        for label in labels {
            if Self.covers(label) {
                args.append("$.\"" + label + "\"")
                clauses.append("json_extract("+field(9)+",?"+String(args.count)+")=1")
            } else {
                args.append(label)
                clauses.append("EXISTS(SELECT 1 FROM labels t WHERE t.id="+field(0)+" AND t.label=?"+String(args.count)+")")
            }
        }
        filterArguments = args
        if flag { clauses.append(field(2)+"=1") }
        clauses.append(field(5)+"<="+high+" AND "+field(6)+">="+low)
        clauses.append("("+field(7)+"=1 OR "+field(5)+">="+low+" OR "+field(6)+"<="+high+" OR "+Self.overlaps(field(8),field(7),field(0),low,high)+")")
        let width = longestPeriod.map { String($0) } ?? "(SELECT span FROM ("+Self.span+"))"
        let available = days.isEmpty ? "0" : multiple == false ? "1" : "EXISTS(SELECT 1 FROM periods INDEXED BY active_periods WHERE first BETWEEN "+low+"-"+width+" AND "+high+")"
        let predicate = clauses.joined(separator:" AND ")
        let source = Self.orderedSource(multiple)
        let facts = "SELECT "+field(0)+" AS id,"+field(1)+" AS category,0 AS km,a,b,pos FROM ("+source+") CROSS JOIN "+OrderedLeaves.windowPositions+" WHERE "+available+" AND "+predicate
        let exact = "SELECT "+field(0)+" AS id,"+field(1)+" AS category,"+field(5)+" AS lo,"+field(6)+" AS hi,"+field(7)+" AS parts,"+field(8)+" AS spans,1 AS weight FROM ("+OrderedLeaves.windows+") CROSS JOIN "+OrderedLeaves.windowPositions+" WHERE "+predicate
        if group == nil && !flag && labels.isEmpty && !days.isEmpty {
            let data = "SELECT json_type(items,'$[9]') IS 'array' AS fast,coalesce(jsonb_extract(items,'$[9]'),jsonb_extract(items,'$[0]')) AS data FROM ("+OrderedLeaves.windows+")"
            projection = Self.intervals(source:data,capacity:60,exact:"1")
        } else {
            projection = exact
        }
        total = "SELECT count(*) AS total FROM ("+exact+")"
        let take = String(max(0,limit))
        let skip = String(max(0,offset))
        let positions = Self.indices(max(1,min(30,limit)), "i")
        if let seed, !lanes.isEmpty && center == nil {
            statement = multiple == false ? Self.singleBatch(facts,seed:seed,lanes:lanes,limit:take,args:&args) : Self.rotated(predicate:predicate, flag:flag, summarized:group == nil && labels.isEmpty,
                                     seed:seed,lanes:lanes,limit:take,args:&args)
        } else if multiple != false {
            let packed = " FROM ("+OrderedLeaves.windows+") CROSS JOIN "+OrderedLeaves.windowPositions+" WHERE "+predicate
            let statistics: String
            if group == nil && labels.isEmpty {
                let leafCount = flag ? 6 : 4
                statistics = """
                SELECT leaf_count AS total FROM (SELECT coalesce(sum(CASE WHEN json_extract(items,'$[3]')=1
                    AND json_extract(items,'$[1]')<=\(high) AND json_extract(items,'$[2]')>=\(low)
                  AND json_type(items,'$[\(leafCount)]')='integer'
                  THEN json_extract(items,'$[\(leafCount)]') ELSE (
                    SELECT count(*) FROM \(OrderedLeaves.windowPositions) WHERE \(predicate)
                  ) END),0) AS leaf_count FROM (\(OrderedLeaves.windows)))
                """
            } else {
                statistics = "SELECT count(*) AS total"+packed
            }
            total = statistics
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

    // At most one physical batch can be retained on this path.
    private static func singleBatch(_ facts:String,seed:UInt32,lanes:[String],limit:String,args:inout [String]) -> String {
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

    private static func rotated(predicate:String,flag:Bool,summarized:Bool,seed:UInt32,lanes:[String],
                                limit:String,args:inout [String]) -> String {
        let index = flag ? 8 : 7
        var counts = [String]()
        let safe = summarized && lanes.allSatisfy { covers($0) }
        for lane in lanes {
            args.append(lane)
            counts.append("count(*) FILTER(WHERE json_extract(items,'$[0]['||pos||'][1]')=?\(args.count))")
        }
        let variables = lanes.indices.map { index in "?\(args.count-lanes.count+index+1)" }
        let full = variables.map { "coalesce(json_extract(items,'$[\(index)].\"'||"+$0+"||'\"'),0)" }
        let dense = safe ? "json_type(items,'$[\(index)]')='object' AND json_extract(items,'$[3]')=1 AND json_extract(items,'$[1]')<=CAST(?2 AS INTEGER) AND json_extract(items,'$[2]')>=CAST(?1 AS INTEGER)" : "0"
        // Accumulate ranks over compact fence counts, never over the skipped
        // members. An unordered physical slot may follow any prior split.
        let statistics = """
        SELECT a,b,CASE WHEN \(dense)
            THEN jsonb_array(json_extract(items,'$[\(flag ? 6 : 4)]'),\(full.joined(separator:",")))
            ELSE (SELECT jsonb_array(count(*),\(counts.joined(separator:","))) FROM \(OrderedLeaves.windowPositions) WHERE \(predicate))
          END AS leaf_counts FROM (\(OrderedLeaves.windows)) LIMIT -1 OFFSET 0
        """
        // A compact directory holds only fences and their counts. Slot order
        // is usually monotone after import. Check it before using it because
        // splits reuse vacant slots anywhere in the collection.
        let width = 32
        let block = indices(width,"j")
        let chunks = indices(width,"chunk")
        let packed = """
        SELECT jsonb_group_array(jsonb_array(a,b,jsonb(leaf_counts))) AS raw,count(*) AS length,
            \((0...variables.count).map { "coalesce(sum(json_extract(leaf_counts,'$[\($0)]')),0) AS n\($0)" }.joined(separator:","))
        FROM (\(statistics))
        """
        let ordered = """
        SELECT CASE WHEN length>\(width*width) OR EXISTS(
          SELECT 1 FROM \(chunks) WHERE chunk*\(width)<length AND EXISTS (
            SELECT 1 FROM (SELECT j+chunk*\(width) AS i FROM \(block)) WHERE i+1<length AND
              (json_extract(raw,'$['||i||'][0]'),json_extract(raw,'$['||i||'][1]'))>
              (json_extract(raw,'$['||(i+1)||'][0]'),json_extract(raw,'$['||(i+1)||'][1]'))
          )
        ) THEN (SELECT jsonb_group_array(jsonb(value) ORDER BY value->>0,value->>1) FROM json_each(raw))
          ELSE raw END AS directory,* FROM (\(packed)) LIMIT -1 OFFSET 0
        """
        let queues = variables.enumerated().map { index, variable in
            let n = "n\(index+1)"
            let start = "(\(seed)%\(n))"
            let measure = "json_extract(directory,'$['||(chunk*\(width)+j)||'][2][\(index+1)]')"
            let sizes = """
            SELECT jsonb_group_array((SELECT sum(\(measure)) FROM \(block))) FROM \(chunks)
            WHERE chunk*\(width)<length
            """
            let bucket = """
            SELECT chunk,\(start)-(SELECT coalesce(sum(json_extract(sizes,'$['||j||']')),0) FROM \(block) WHERE j<chunk) AS residual
            FROM (SELECT (\(sizes)) AS sizes LIMIT -1 OFFSET 0) CROSS JOIN \(chunks)
            WHERE chunk*\(width)<length AND residual>=0 ORDER BY chunk DESC LIMIT 1
            """
            let seek = """
            SELECT chunk*\(width)+k AS i,residual-(SELECT coalesce(sum(\(measure)),0) FROM \(block) WHERE j<k) AS skip
            FROM (\(bucket)) CROSS JOIN \(indices(width,"k"))
            WHERE chunk*\(width)+k<length AND skip>=0 ORDER BY k DESC LIMIT 1
            """
            // For larger directories SQLite ranks the compact summaries
            // directly. Neither strategy retains the skipped member IDs.
            let large = """
            SELECT i,\(start)-base AS skip FROM (
              SELECT key AS i,coalesce(sum(json_extract(value,'$[2][\(index+1)]')) OVER (
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0) AS base
              FROM json_each(directory)
            ) WHERE base<=\(start) ORDER BY i DESC LIMIT 1
            """
            func slice(_ target:String?) -> String {
                let lower = target == nil ? "" : "WHERE (a,b)>=(json_extract(directory,'$['||i||'][0]'),json_extract(directory,'$['||i||'][1]'))"
                let source = """
                SELECT json_extract(items,'$[0]['||pos||'][0]') AS id FROM (
                  SELECT jsonb(items) AS items FROM window_leaves \(lower) ORDER BY a,b LIMIT -1 OFFSET 0
                ) CROSS JOIN \(OrderedLeaves.windowPositions)
                WHERE json_extract(items,'$[0]['||pos||'][1]')=\(variable) AND \(predicate)
                """
                guard let target else { return "(SELECT jsonb_group_array(id) FROM ("+source+" LIMIT "+limit+"))" }
                // The residual lies in a single fence of at most 60 members.
                return """
                (SELECT jsonb_group_array(json_extract(ids,'$['||(skip+j)||']'))
                 FROM (SELECT skip,(SELECT jsonb_group_array(id) FROM (\(source) LIMIT 60+\(limit))) AS ids
                       FROM (\(target)) LIMIT -1 OFFSET 0)
                 CROSS JOIN \(block) WHERE j<\(limit) AND skip+j<json_array_length(ids))
                """
            }
            return """
            CASE WHEN \(n)=0 THEN jsonb('[]') ELSE (
              SELECT jsonb_group_array(json_extract(CASE WHEN step%2=0 THEN original ELSE rotated END,'$['||(step/2)||']'))
              FROM (SELECT \(slice(nil)) AS original,CASE WHEN length<=\(width*width) THEN \(slice(seek)) ELSE \(slice(large)) END AS rotated LIMIT -1 OFFSET 0)
              CROSS JOIN \(indices(60,"step"))
              WHERE step<2*min(\(n),\(limit)) AND CASE WHEN step%2=0 THEN step/2<=(step/2+\(n)-\(start))%\(n)
                ELSE step/2+\(start)<\(n) AND \(start)>0 END
            ) END
            """
        }
        return """
        SELECT json_extract(queues,'$['||lane||']['||turn||']') AS id,total FROM (
          SELECT n0 AS total,jsonb_array(\(queues.joined(separator:","))) AS queues FROM (\(ordered)) LIMIT -1 OFFSET 0
        ) CROSS JOIN \(indices(30,"turn")) CROSS JOIN \(indices(lanes.count,"lane"))
        WHERE id IS NOT NULL LIMIT \(limit)
        """

    }
}

extension WindowCoverage {
    /// Intersect the selected intervals with a calendar of at most 31 consecutive keys.
    /// Each member contributes one bit per day, even with overlapping intervals.
    public func dailyCounts(first: Int, lanes: [String]) -> (statement: String, arguments: [String])? {
        dailyCounts(first: first, lanes: lanes, memberBound: nil)
    }

    /// Uses the revision-pinned collection size as an upper bound on every daily field.
    func dailyCounts(first: Int, lanes: [String], memberBound: Int?) -> (statement: String, arguments: [String])? {
        guard !lanes.isEmpty, lanes.count <= 16,
              first >= 0, first <= 99999969 else { return nil }
        let end = first + 30
        let match = Self.overlaps("spans","parts","item.id","(day+\(first))","(day+\(first))")
        let masks = """
        SELECT category,weight,CASE WHEN parts=1
          THEN ((1<<(min(hi,\(end))-\(first)+1))-1) & ~((1<<(max(lo,\(first))-\(first)))-1)
          ELSE (SELECT coalesce(sum(1<<day),0) FROM \(Self.indices(31,"day"))
                WHERE day+\(first) BETWEEN lo AND hi AND \(match)) END AS mask
        FROM (\(projection) LIMIT -1 OFFSET 0) item
        WHERE lo<=\(end) AND hi>=\(first) LIMIT -1 OFFSET 0
        """
        // Group the bounded projection once. Lanes are values, never additional
        // accumulators. Order the small output by day and caller-supplied lane.
        var args = filterArguments
        var order = "CASE category"
        for (index, lane) in lanes.enumerated() {
            args.append(lane)
            order += " WHEN ?\(args.count) THEN \(index)"
        }
        order += " END"
        if let bound = memberBound, bound >= 0 {
            // Each member contributes at most once for a given day. Every
            // partial sum fits too, so neither carry nor REAL promotion can
            // change an adjacent counter. Leave the signed high bit unused.
            let width = max(1, Int.bitWidth - bound.leadingZeroBitCount)
            if width * lanes.count <= 63 {
                let field = UInt64.max >> (64 - width)
                let names = lanes.indices.map { "?" + String(filterArguments.count + 1 + $0) }
                let counters = (0..<31).map { "sum(contribution) FILTER(WHERE mask & \(1 << $0))" }
                let sql = """
                SELECT day+\(first) AS d,json_extract(jsonb_array(\(names.joined(separator:","))),'$['||lane||']') AS category,
                       (json_extract(cells,'$['||day||']') >> (lane*\(width))) & \(field) AS total
                FROM (SELECT jsonb_array(\(counters.joined(separator:","))) AS cells
                      FROM (SELECT mask,weight << (\(width)*(\(order))) AS contribution
                            FROM (\(masks)) LIMIT -1 OFFSET 0))
                CROSS JOIN \(Self.indices(31,"day")) CROSS JOIN \(Self.indices(lanes.count,"lane"))
                WHERE total>0
                """
                return (sql, args)
            }
        }
        let sums = (0..<31).map { "sum(weight) FILTER(WHERE mask & \(1 << $0))" }
        let sql = """
        SELECT day+\(first) AS d,category,json_extract(cells,'$['||day||']') AS total
        FROM (
          SELECT category,\(order) AS lane,jsonb_array(\(sums.joined(separator:","))) AS cells
          FROM (\(masks)) WHERE \(order) IS NOT NULL GROUP BY category
        ) CROSS JOIN \(Self.indices(31,"day"))
        WHERE total>0 ORDER BY day,lane
        """
        return (sql,args)
    }
}

extension WindowCoverage {
    /// Traverse a bounded ordered page, including the last possible date
    /// so callers can skip expired payloads without changing cursor positions.
    public static func datedKeys(limit: Int) -> String {
        precondition((1...30).contains(limit))
        return """
        SELECT json_extract(entries,'$['||pos||'][0]') AS ordering,
               json_extract(entries,'$['||pos||'][1]') AS id,
               json_extract(items,'$[0]['||pos||'][6]') AS lastDay,
               json_extract(items,'$[0]['||pos||'][0]') AS indexedID
        FROM (SELECT upper_order,upper_id,entries FROM key_leaves
              WHERE (upper_order,upper_id)>(?1,?2) ORDER BY upper_order,upper_id LIMIT 2) leaf
        CROSS JOIN window_leaves ON (a,b)=(leaf.upper_order,leaf.upper_id)
        CROSS JOIN \(OrderedLeaves.windowPositions)
        WHERE pos<json_array_length(entries) AND (ordering,id)>(?1,?2)
        LIMIT \(limit)
        """
    }
}

extension WindowCoverage {
    /// Project only active documents. A continuation is the upper fence and
    /// the last position consumed in that fence, valid for one revision.
    public static func datedProjection(limit: Int) -> String {
        precondition((1...30).contains(limit))
        // A cursor advances past expired members as well as the active page.
        // Count only fence lengths between the two positions. This also
        // catches a truncated tail instead of trusting the advertised size.
        return """
        SELECT CASE WHEN hits=\(limit) THEN (
            SELECT coalesce(sum(json_array_length(items,'$[0]')),0)
            FROM window_leaves WHERE (a,b)>=(?1,?2) AND (a,b)<(page.a,page.b)
          )+pos+1 ELSE (
            SELECT coalesce(sum(json_array_length(items,'$[0]')),0)
            FROM window_leaves WHERE (a,b)>=(?1,?2)
          ) END-CAST(?3 AS INTEGER)-1 AS scanned,a,b,pos,json_entries
        FROM (
          SELECT count(*) AS hits,
            json_extract(json_group_array(a),'$[#-1]') AS a,
            json_extract(json_group_array(b),'$[#-1]') AS b,
            json_extract(json_group_array(pos),'$[#-1]') AS pos,
            json_group_array(json_array(k,firstDay,lastDay,json_extract(documents,?5),
              json_extract(documents,?6),json_extract(documents,?7),json_extract(documents,?8),
              json_extract(documents,?9))) AS json_entries
          FROM (
            SELECT a,b,pos,json_extract(items,'$[0]['||pos||'][0]') AS k,
              json_extract(items,'$[0]['||pos||'][5]') AS firstDay,
              json_extract(items,'$[0]['||pos||'][6]') AS lastDay
            FROM (SELECT a,b,items FROM window_leaves WHERE (a,b)>=(?1,?2) ORDER BY a,b LIMIT -1 OFFSET 0)
            CROSS JOIN \(OrderedLeaves.windowPositions)
            WHERE pos<json_array_length(items,'$[0]') AND (a,b,pos)>(?1,?2,CAST(?3 AS INTEGER))
              AND lastDay>=CAST(?4 AS INTEGER)
            LIMIT \(limit) OFFSET 0
          ) LEFT JOIN document_groups ON id=k
        ) page
        """
    }
}
