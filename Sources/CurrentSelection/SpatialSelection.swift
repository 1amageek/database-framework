#if canImport(RelationStore)
import RelationStore
#endif

/// Bound all candidates by the index before applying exact predicates.
/// The page and the independent count share the same membership expression.
public struct SpatialSelection: Sendable {
    /// Only a sentinel fence remains when one block covers the world.
    public static let span = "SELECT 0 AS span,EXISTS(SELECT 1 FROM spatial_blocks WHERE north<91) AS multiple"
    public let arguments: [String]
    private let predicate, km, bottom, top, latitude: String
    private let distanceOrder, unrestricted: Bool
    private let envelope, longitude, longitudeTest: String
    private let containment: String
    private let fixedRadius: String?

    public init(days:Range<Int>, group:String?, flag:Bool, bounds:[Double]?,
                center:(Double,Double)?, radius:Double?, labels:[String] = [],includedGroups:[String] = []) {
        var args = [String(days.lowerBound),String(days.upperBound-1)]
        let geo = SelectionWindow.spatial(latitude:"lat",longitude:"lon",bounds:bounds,
                                           center:center,radius:radius,args:&args)
        var tests = geo.0
        let start = "CAST(?1 AS INTEGER)", end = "CAST(?2 AS INTEGER)"
        if days.isEmpty { tests.append("0") }
        tests.append("firstDay<="+end+" AND lastDay>="+start)
        tests.append("(parts=1 OR firstDay>="+start+" OR lastDay<="+end+" OR "+WindowCoverage.overlaps("spans","parts","point.id",start,end)+")")
        if let group {
            args.append(group)
            let slots = [args.count] + includedGroups.map { value in args.append(value); return args.count }
            tests.append("category IN ("+slots.map { "?"+String($0) }.joined(separator:",")+")")
        }
        if flag { tests.append("photo=1") }
        for label in labels {
            if WindowCoverage.covers(label) {
                args.append("$.\"" + label + "\"")
                tests.append("json_extract(terms,?"+String(args.count)+")=1")
                continue
            }
            args.append(label)
            tests.append("EXISTS(SELECT 1 FROM labels t WHERE t.id=point.id AND t.label=?"+String(args.count)+")")
        }
        let box = bounds?.count == 4
        let lat = "CAST(?"+String(box ? 7 : 3)+" AS REAL)"
        latitude = lat
        longitude = "CAST(?"+String(box ? 8 : 4)+" AS REAL)"
        fixedRadius = radius != nil && center != nil ? "CAST(?"+String(box ? 9 : 5)+" AS REAL)" : nil
        let south = box ? "CAST(?4 AS REAL)" : "-90"
        let north = box ? "CAST(?6 AS REAL)" : "90"
        if center != nil && radius != nil {
            let delta = "CAST(?"+String(box ? 9 : 5)+" AS REAL)*180.0/(6371*pi())+0.00000001"
            bottom = "max("+south+","+lat+"-("+delta+"))"
            top = "min("+north+","+lat+"+("+delta+"))"
        } else {
            bottom = south
            top = north
        }
        let simple = radius == nil && group == nil && !flag && labels.isEmpty && !days.isEmpty
        unrestricted = bounds == nil && simple
        if simple, let bounds, bounds.count == 4 {
            containment = SpatialBlocks.contained(west:"CAST(?3 AS REAL)",south:south,
                east:"CAST(?5 AS REAL)",north:north,crossing:bounds[2] < bounds[0])
        } else {
            containment = unrestricted ? "1" : "0"
        }
        if box, let bounds {
            func intersects(_ min:String, _ max:String) -> String {
                "("+max+">=CAST(?3 AS REAL) " + (bounds[2] >= bounds[0] ? "AND" : "OR") + " "+min+"<=CAST(?5 AS REAL))"
            }
            envelope = intersects("summary->>2","summary->>3")
            let lon = "json_extract(data,'$['||pos||'][4]')"
            longitudeTest = intersects(lon,lon)
        } else {
            envelope = "1"
            longitudeTest = "1"
        }
        arguments = args
        predicate = tests.joined(separator:" AND ")
        km = geo.1
        distanceOrder = center != nil
    }

    private func matches(radius:String? = nil, reach:String? = nil, partial:Bool = false, single:Bool = false, periods:Bool = false) -> String {
        var low = bottom, high = top
        if let radius {
            let span = "("+radius+")*180.0/(6371*pi())+0.00000001"
            low = "max("+low+","+latitude+"-("+span+"))"
            high = "min("+high+","+latitude+"+("+span+"))"
        }
        let blocks = single ? "spatial_blocks WHERE north=91 AND east=181 AND fence=''" : SpatialBlocks.range(south:low,north:high)
        var intersects = envelope
        if let bound = radius ?? fixedRadius {
            // Along the shortest path |latitude| never exceeds this
            // conservative poleward bound. Beyond the pole use all longitudes.
            let angle = "(("+bound+")*180.0/(6371*pi())+0.00000001)"
            let pole = "(abs("+latitude+")+"+angle+")"
            let span = "("+angle+"/cos("+pole+"*pi()/180.0))"
            let west = "("+longitude+"-"+span+")"
            let east = "("+longitude+"+"+span+")"
            intersects += " AND ("+pole+">=90 OR (summary->>3>="+west+" AND summary->>2<="+east+") OR summary->>3>="+west+"+360 OR summary->>2<="+east+"-360)"
        }
        let columns = ["id","category","photo","lat","lon","firstDay","lastDay","parts","spans","terms","ordering"]
        let projection = columns.enumerated().map { index,name in
            "json_extract(data,'$['||pos||'][\(index)]') AS "+name
        }.joined(separator:",")
        let output = periods ? "id,category,firstDay AS lo,lastDay AS hi,parts,spans,1 AS weight" : "id,ordering,category,"+km+" AS km"
        let outer = reach == nil ? "" : "r,"
        let source = reach.map { "(SELECT "+$0+" AS r LIMIT -1 OFFSET 0) CROSS JOIN " } ?? ""
        let range = partial ? "WHERE " : "FROM "+source+blocks+" AND "
        return """
        SELECT \(outer)\(output) FROM (
          SELECT \(outer)\(projection) FROM (SELECT \(outer)jsonb(points) AS data \(range) (summary IS NULL OR (summary->>1>=\(low) AND summary->>0<=\(high) AND \(intersects))) LIMIT -1 OFFSET 0)
          CROSS JOIN \(SpatialBlocks.positions) WHERE pos<json_array_length(data)
        ) point WHERE lat BETWEEN \(low) AND \(high) AND \(predicate)
        """
    }

    // A single interval covering the search window is sufficient to
    // count a whole block when the full envelope is also contained.
    private var complete:String {
        containment+" AND summary IS NOT NULL AND summary->>6=1 AND summary->>4<=CAST(?2 AS INTEGER) AND summary->>5>=CAST(?1 AS INTEGER)"
    }

    public var total:String {
        if containment == "0" { return "SELECT count(*) AS total FROM ("+matches()+")" }
        let partial = matches(partial:true)
        let blocks = SpatialBlocks.range(south: bottom, north: top)
        return "SELECT coalesce(sum(CASE WHEN "+complete+" THEN summary->>7 ELSE (SELECT count(*) FROM ("+partial+")) END),0) AS total FROM "+blocks
    }

    public func page(limit:Int, offset:Int, single:Bool = false) -> String {
        guard (1...30).contains(limit),offset >= 0,offset <= Int.max-limit else {
            return "SELECT id,0 AS total FROM members WHERE 0 AND ?"+String(arguments.count)+" IS NULL"
        }
        let take = String(limit), skip = String(offset)
        let indices = WindowCoverage.indices(limit,"i")
        let source = matches(single:single)
        if single {
            let page = WindowCoverage.pageIndex(source,offset:skip,limit:take)
            return "SELECT json_extract(ids,'$['||i||']') AS id,total FROM ("+page+") CROSS JOIN "+indices+" WHERE i<total-"+skip
        }
        let slice = " ORDER BY km,ordering,id LIMIT "+take+" OFFSET "+skip
        if !distanceOrder {
            // Fully contained blocks certify membership without materializing
            // matches. Count equality also rules out missing locations.
            let sorted = "SELECT id FROM ("+source+")"+slice
            let ordered = "SELECT id FROM members INDEXED BY ordered_members ORDER BY ordering,id LIMIT "+take+" OFFSET "+skip
            let page = "CASE WHEN total=(SELECT size FROM collection_head) THEN (SELECT jsonb_group_array(id) FROM ("+ordered+")) ELSE (SELECT jsonb_group_array(id) FROM ("+sorted+")) END"
            return "SELECT json_extract(ids,'$['||i||']') AS id,total FROM (SELECT total,"+page+" AS ids FROM ("+total+" LIMIT -1 OFFSET 0) WHERE total>"+skip+" LIMIT -1 OFFSET 0) CROSS JOIN "+indices+" WHERE i<total-"+skip
        }
        // A successful inclusive probe proves that no point outside it
        // can enter this slice. Use independent index probes. Correlated
        // recursive scans materialize the slot relation once per block.
        let probes = [32,128,512,2048,8192].map { distance in
            let r = String(distance)
            let candidates = matches(radius:r)
            return "WHEN EXISTS(SELECT 1 FROM ("+candidates+") WHERE km<="+r+" LIMIT 1 OFFSET "+String(offset+limit-1)+") THEN "+r
        }
        let reach = "CASE "+probes.joined(separator:" ")+" ELSE 20016 END"
        let narrowed = matches(radius:"r",reach:reach)
        let ranked = "SELECT id,("+total+") AS total FROM (SELECT id FROM ("+narrowed+") WHERE km<=r"+slice
        if !unrestricted { return ranked+")" }
        // If every indexed point is the same and all periods qualify,
        // binary ordering is already the final order. Verify that there
        // are no unlocated members before using the ordered index.
        return """
        SELECT json_extract(ids,'$['||i||']') AS id,total FROM (
          SELECT total,CASE WHEN tied AND total=(SELECT size FROM collection_head)
            THEN (SELECT jsonb_group_array(id) FROM (
              SELECT id FROM members INDEXED BY ordered_members ORDER BY ordering,id LIMIT \(take) OFFSET \(skip)))
            ELSE (SELECT jsonb_group_array(id) FROM (SELECT id FROM (\(narrowed)) WHERE km<=r\(slice)))
            END AS ids FROM (
              SELECT min(\(complete)) AND min(summary->>0)=max(summary->>1)
                AND min(summary->>2)=max(summary->>3) AS tied,
                CASE WHEN min(\(complete)) THEN sum(summary->>7) ELSE (\(total)) END AS total
              FROM spatial_blocks WHERE north>=-90
            ) WHERE total>\(skip) LIMIT -1 OFFSET 0
        ) CROSS JOIN \(indices) WHERE i<total-\(skip)
        """
    }

    var intervals: String {
        if containment == "0" { return matches(periods:true) }
        let fast = "(("+containment+") AND json_type(summary,'$[8]') IS 'array')"
        let source = """
        SELECT \(fast) AS fast,CASE WHEN \(fast) THEN jsonb_extract(summary,'$[8]') ELSE jsonb(points) END AS data
        FROM \(SpatialBlocks.range(south:bottom,north:top))
        AND (summary IS NULL OR (summary->>1>=\(bottom) AND summary->>0<=\(top) AND \(envelope)))
        """
        let exact = "json_extract(data,'$['||pos||'][3]') BETWEEN "+bottom+" AND "+top+" AND "+longitudeTest
        return WindowCoverage.intervals(source:source,capacity:SpatialBlocks.capacity,exact:exact)
    }

    var members:String { matches() }

    public func rotatedPage(seed:UInt32,lanes:[String],limit:Int) -> (statement:String,arguments:[String]) {
        var args = arguments
        let sql = SelectionWindow.rotation(matches(),order:"km,ordering,id",seed:seed,lanes:lanes,limit:limit,args:&args)
        return (sql,args)
    }
}
