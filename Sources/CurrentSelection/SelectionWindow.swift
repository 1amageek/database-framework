/// A statement and its bound arguments share one request lifetime.
/// Scope and interval matches use posting identities, never display ranks.
public struct SelectionWindow: Sendable {
    public let arguments: [String]
    private let selection: String
    private let geography: SpatialSelection?
    public init(days: Range<Int>, terms: [String], bounds: [Double]?,
                center: (Double,Double)?, radius: Double?) {
        self.init(days:days,terms:terms,bounds:bounds,center:center,radius:radius,reference:false)
    }

    @_spi(Verification)
    public init(days:Range<Int>, terms:[String], bounds:[Double]?, center:(Double,Double)?, radius:Double?, reference:Bool) {
        if !reference && (center != nil || bounds != nil || radius != nil) {
            let geo = SpatialSelection(days:days,group:nil,flag:false,bounds:bounds,center:center,radius:radius,labels:terms)
            geography = geo
            arguments = geo.arguments
            selection = geo.members
            return
        }
        geography = nil
        var args = [String(days.lowerBound),String(days.upperBound-1)]
        let spatial = SelectionWindow.spatial(latitude:"m.latitude",longitude:"m.longitude",bounds:bounds,center:center,radius:radius,args:&args)
        var clauses = spatial.0
        let distance = spatial.1
        for term in terms {
            args.append(term)
            clauses.append("m.id IN (SELECT id FROM labels WHERE label=?\(args.count))")
        }
        let starts = "first BETWEEN CAST(?1 AS INTEGER)-(SELECT max(last-first) FROM periods INDEXED BY widest_period) AND CAST(?2 AS INTEGER) AND last>=CAST(?1 AS INTEGER)"
        if terms.isEmpty && bounds == nil && radius == nil {
            clauses.append("m.id IN (SELECT id FROM periods INDEXED BY active_periods WHERE "+starts+")")
        } else {
            clauses.append("EXISTS(SELECT 1 FROM periods p WHERE p.id=m.id AND p.first<=CAST(?2 AS INTEGER) AND p.last>=CAST(?1 AS INTEGER))")
        }
        if days.isEmpty { clauses.append("0") }
        selection = "SELECT m.id,m.ordering,m.category,"+distance+" AS km FROM members m WHERE "+clauses.joined(separator:" AND ")
        arguments = args
    }
    public func page(limit: Int, offset: Int) -> String {
        if let geography { return geography.page(limit:limit,offset:offset) }
        return "SELECT id,count(*) OVER () AS total FROM ("+selection+") ORDER BY km,ordering,id LIMIT \(max(0,limit)) OFFSET \(max(0,offset))"
    }
    public var total: String { geography?.total ?? "SELECT count(*) AS total FROM ("+selection+")" }

    public func rotatedPage(seed: UInt32, lanes: [String], limit: Int) -> (statement: String, arguments: [String]) {
        var args = arguments
        let sql = Self.rotation(selection,order:"km,ordering,id",seed:seed,lanes:lanes,limit:limit,args:&args)
        return (sql,args)
    }

    // A member appears at its earlier position in the two interleaved
    // sequences. Ranking these positions removes duplicates before taking
    // one member per category per round.
    static func rotation(_ source:String, order:String, seed:UInt32, lanes:[String], limit:Int,
                         args:inout [String]) -> String {
        var priority = "CASE category"
        for (i,name) in lanes.enumerated() {
            args.append(name)
            priority += " WHEN ?\(args.count) THEN \(i)"
        }
        priority = lanes.isEmpty ? "category" : priority+" ELSE \(lanes.count) END"
        return """
        SELECT id,total FROM (
          WITH ranked AS (
            SELECT id,category,row_number() OVER (PARTITION BY category ORDER BY \(order))-1 AS n,
                   count(*) OVER (PARTITION BY category) AS size,count(*) OVER () AS total
            FROM (\(source))
          )
          SELECT id,total,category,\(priority) AS lane,
                 row_number() OVER (PARTITION BY category ORDER BY min(n*2,((n+size-(\(seed)%size))%size)*2+1)) AS turn
          FROM ranked
        ) ORDER BY turn,lane,category LIMIT \(max(0,limit))
        """
    }

    public func counts(first: Int, last: Int) -> String {
        Self.counts(selection,first:first,last:last)
    }
    static func counts(_ selection:String, first:Int,last:Int) -> String {
        "SELECT * FROM (WITH RECURSIVE days(d) AS (SELECT \(first) UNION ALL SELECT d+1 FROM days WHERE d<\(last) AND d<\(first)+30), " +
        "chosen AS MATERIALIZED ("+selection+") SELECT d,category,count(DISTINCT c.id) AS total FROM chosen c JOIN periods p ON p.id=c.id JOIN days ON d BETWEEN p.first AND p.last GROUP BY d,category)"
    }
}

extension SelectionWindow {
    static func spatial(latitude: String,longitude: String,bounds:[Double]?,center:(Double,Double)?,
                        radius:Double?,args:inout [String]) -> ([String],String) {
        func bind(_ value: Double) -> String {
            args.append(String(value))
            return "CAST(?\(args.count) AS REAL)"
        }
        var clauses = [String]()
        var distance = "0.0"
        if let box = bounds {
            if box.count == 4 {
                let w = bind(box[0]), s = bind(box[1]), e = bind(box[2]), n = bind(box[3])
                clauses.append(latitude+" BETWEEN "+s+" AND "+n)
                clauses.append(box[2] >= box[0] ? longitude+" BETWEEN "+w+" AND "+e
                    : "("+longitude+">="+w+" OR "+longitude+"<="+e+")")
            } else { clauses.append("0") }
        }
        if let (y,x) = center {
            let lat = bind(y), lon = bind(x)
            clauses.append(latitude+" IS NOT NULL")
            let dy = "sin(("+latitude+"-"+lat+")*pi()/360.0)"
            let dx = "sin(("+longitude+"-"+lon+")*pi()/360.0)"
            let h = "min(1.0,max(0.0,"+dy+"*"+dy+"+cos("+lat+"*pi()/180.0)*cos("+latitude+"*pi()/180.0)*"+dx+"*"+dx+"))"
            distance = "12742.0*atan2(sqrt("+h+"),sqrt(1.0-"+h+"))"
            if let radius {
                let km = bind(radius)
                clauses.append(latitude+" BETWEEN "+lat+"-"+km+"*180.0/(6371*pi()) AND "+lat+"+"+km+"*180.0/(6371*pi())")
                clauses.append(distance+"<="+km)
            }
        } else if radius != nil { clauses.append("0") }
        return (clauses,distance)
    }
}
