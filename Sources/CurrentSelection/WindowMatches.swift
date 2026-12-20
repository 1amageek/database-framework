/// A key is relative to a single statement's ordered fences. It never
/// crosses a revision boundary or becomes a persistent identifier.
public struct WindowMatches {
    public enum Failure: Error { case index }
    let masks: [UInt64]
    public let total: Int

    public init(_ masks:[UInt64]) throws(Failure) {
        guard masks.allSatisfy({ $0 >> 60 == 0 }) else { throw .index }
        self.masks = masks
        total = masks.reduce(0) { $0 + $1.nonzeroBitCount }
    }

    public func page(offset:Int,limit:Int) -> [Int] {
        var skip = offset
        var keys = [Int]()
        for (i,mask) in masks.enumerated() {
            if keys.count >= limit { break }
            if skip >= mask.nonzeroBitCount { skip -= mask.nonzeroBitCount; continue }
            var rest = mask
            while rest != 0 && keys.count < limit {
                if skip > 0 { skip -= 1 }
                else { keys.append(i*60 + rest.trailingZeroBitCount) }
                rest &= rest-1
            }
        }
        return keys
    }

    public func nearest(_ groups:[String],offset:Int,limit:Int) throws(Failure) -> [Int] {
        guard groups.count == masks.count, offset >= 0, offset <= total, (1...30).contains(limit)
        else { throw .index }
        var best = [(Double,Int)]()
        for (i,group) in groups.enumerated() {
            var mask = masks[i]
            for pair in group.utf8.split(separator:44) {
                let fields = pair.split(separator:58)
                guard fields.count == 2,let slot = Int(String(decoding:fields[0],as:UTF8.self)),
                      (0..<60).contains(slot), mask & (1<<slot) != 0,
                      let km = Double(String(decoding:fields[1],as:UTF8.self)),km.isFinite,km >= 0
                else { throw .index }
                mask &= ~(1<<slot)
                best.append((km,i*60+slot))
            }
            guard mask == 0 else { throw .index }
            best.sort { $0.0 == $1.0 ? $0.1 < $1.1 : $0.0 < $1.0 }
            if best.count > offset+limit { best.removeLast(best.count-offset-limit) }
        }
        return best.dropFirst(offset).map { $0.1 }
    }
}
