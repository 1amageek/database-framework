/// A statement and its bound arguments share one request lifetime.
/// Scope and interval matches use posting identities, never display ranks.
public struct SelectionWindow: Sendable {
    public let arguments: [String]
    private let selection: String
    public init(days: Range<Int>, terms: [String], bounds: [Double]?,
                center: (Double,Double)?, radius: Double?) {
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
        "SELECT id,km,count(*) OVER () AS total FROM ("+selection+") ORDER BY km,ordering,id LIMIT \(max(0,limit)) OFFSET \(max(0,offset))"
    }
    public var total: String { "SELECT count(*) AS total FROM ("+selection+")" }

    /// Return two bounded slices per group for the application's daily rotation.
    public func lanes(seed: UInt32, limit: Int) -> String {
        let n = String(max(0,limit))
        return "SELECT * FROM (WITH ranked AS (SELECT id,category,km,row_number() OVER (PARTITION BY category ORDER BY km,ordering,id)-1 AS pos,count(*) OVER (PARTITION BY category) AS total FROM ("+selection+")) " +
            "SELECT * FROM ranked WHERE pos<"+n+" OR (pos+total-("+String(seed)+"%total))%total<"+n+" ORDER BY category,pos)"
    }

    public func counts(first: Int, last: Int) -> String {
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
