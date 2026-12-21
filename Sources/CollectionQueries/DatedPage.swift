import DatabaseTypes

extension CollectionReader {
    /// Selects active identifiers and four field values. The cursor is opaque to consumers.
    public func datedPage(from day:Int, limit:Int, after cursor:String?, fields:[[String]],
                          visit: (String,Int,Int,FieldValue,FieldValue,FieldValue,FieldValue) throws -> Void)
        throws -> (scanned: Int, continuation:String?) {
        guard (1...30).contains(limit), fields.count == 5 else { throw Failure.invalidRequest }
        var position = 0
        var previous = ["","","-1"]
        if let cursor {
            let parts = cursor.split(separator:"|", maxSplits:3, omittingEmptySubsequences:false)
            guard parts.count == 4, let offset = Int(parts[0]), offset > 0, offset < count,
                  let slot = Int(parts[3]), (0..<60).contains(slot), parts.allSatisfy({ !$0.isEmpty })
            else { throw Failure.invalidCursor }
            position = offset
            previous = parts.suffix(3).map(String.init)
        }
        let paths = try fields.map(Self.path)
        let statement = WindowCoverage.datedProjection(limit:limit)
        let row = try Self.single(statement,previous + [String(day)] + paths)
        let scanned = try row.number("scanned")
        guard case .array(let active) = row["entries"], scanned >= 0, scanned <= count-position,
              active.count <= scanned, active.count <= limit, scanned == count-position || active.count == limit
        else { throw Failure.incomplete }
        var continuation:String?
        if position + scanned < count {
            let a = try row.text("a")
            let b = try row.text("b")
            let slot = try row.number("pos")
            continuation = String(position+scanned) + "|" + a + "|" + b + "|" + String(slot)
        }
        for value in active {
            guard case .array(let fields) = value, fields.count == 8, fields[0] == fields[3],
                  case .string(let id) = fields[0], case .int64(let first) = fields[1],
                  case .int64(let end) = fields[2], let lower = Int(exactly:first), let upper = Int(exactly:end)
            else { throw Failure.incomplete }
            try visit(id,lower,upper,fields[4],fields[5],fields[6],fields[7])
        }
        return (scanned,continuation)
    }
}
