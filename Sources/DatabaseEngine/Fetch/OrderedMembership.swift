/// Sparse 64-position words. Each bit is the position in the immutable order.
public struct OrderedMembership: Sendable {
    private var words: [Int: UInt64] = [:]

    public func contains(_ index: Int) -> Bool {
        index >= 0 && words[index / 64, default: 0] & (UInt64(1) << (index % 64)) != 0
    }

    public mutating func insert(_ index: Int) {
        precondition(index >= 0 && index / 64 < Int.max / 64)
        if contains(index) { return }
        count += 1
        words[index / 64, default: 0] |= UInt64(1) << (index % 64)
    }

    public mutating func formUnion(_ other: Self) {
        for (key, value) in other.words {
            count += (value & ~words[key, default: 0]).nonzeroBitCount
            words[key, default: 0] |= value
        }
    }

    public mutating func intersect(_ other: Self) {
        for key in words.keys {
            let bits = words[key, default: 0] & other.words[key, default: 0]
            count -= words[key, default: 0].nonzeroBitCount - bits.nonzeroBitCount
            words[key] = bits == 0 ? nil : bits
        }
    }

    public var encoded: [Int64] {
        var data: [Int64] = []
        data.reserveCapacity(words.count * 2)
        for key in words.keys.sorted() {
            data.append(Int64(key))
            data.append(Int64(bitPattern: words[key, default: 0]))
        }
        return data
    }

    public init() {}

    public init(validating data: [Int64]) throws(MembershipError) {
        guard data.count.isMultiple(of: 2) else { throw .invalidWords }
        for index in stride(from: 0, to: data.count, by: 2) {
            guard let key = Int(exactly: data[index]), key >= 0, key < Int.max / 64,
                  words[key] == nil, data[index + 1] != 0 else { throw .invalidWords }
            let bits = UInt64(bitPattern: data[index + 1])
            count += bits.nonzeroBitCount
            words[key] = bits
        }
    }

    public private(set) var count = 0

    public func positions(skipping: Int, limit: Int) -> [Int] {
        guard skipping >= 0, skipping < count, limit > 0 else { return [] }
        var offset = skipping
        var result: [Int] = []
        for key in words.keys.sorted() {
            var bits = words[key, default: 0]
            if offset >= bits.nonzeroBitCount {
                offset -= bits.nonzeroBitCount
                continue
            }
            while bits != 0 {
                if offset > 0 { offset -= 1 }
                else { result.append(key * 64 + bits.trailingZeroBitCount) }
                if result.count == limit { return result }
                bits &= bits - 1
            }
        }
        return result
    }
}

public enum MembershipError: Error, Sendable { case invalidWords }

extension Array where Element == OrderedMembership {
    public func page(offset: Int, limit: Int) -> [Int] {
        guard offset >= 0, limit > 0 else { return [] }
        var skip = offset
        var result: [Int] = []
        for members in self {
            let count = members.count
            if skip >= count { skip -= count; continue }
            result += members.positions(skipping: skip, limit: limit - result.count)
            if result.count == limit { break }
            skip = 0
        }
        return result
    }
}
