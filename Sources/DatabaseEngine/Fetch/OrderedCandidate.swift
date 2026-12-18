import DatabaseKit
import DatabaseTypes

struct OrderedCandidate: Sendable {
    let key: ByteString
    let values: [FieldValue]
    let model: PersistedModel
    let bytes: ByteString
    let reservation: DatabaseIntermediateReservation
}

/// A max heap. The least competitive retained row is always at the root.
struct OrderedCandidates<Model: Persistable> {
    let order: [SortDescriptor<Model>]
    let meter: DatabaseWorkMeter
    let capacity: Int
    private(set) var rows: [OrderedCandidate] = []

    init(order: [SortDescriptor<Model>], meter: DatabaseWorkMeter, capacity: Int) {
        self.order = order
        self.meter = meter
        self.capacity = capacity
    }

    func precedes(_ lhs: [FieldValue], _ leftKey: ByteString, _ rhs: [FieldValue], _ rightKey: ByteString) throws -> Bool {
        for i in order.indices {
            try meter.consume(at: .sortComparison)
            let comparison = try order[i].compare(lhs[i], rhs[i])
            if comparison != .equal { return comparison == .lessThan }
        }
        return leftKey.lexicographicallyPrecedes(rightKey)
    }

    func precedes(_ lhs: OrderedCandidate, _ rhs: OrderedCandidate) throws -> Bool {
        try precedes(lhs.values, lhs.key, rhs.values, rhs.key)
    }

    mutating func admit(_ candidate: OrderedCandidate) throws {
        if rows.count < capacity {
            rows.append(candidate)
            var child = rows.count - 1
            while child > 0 {
                let parent = (child - 1) / 2
                guard try precedes(rows[parent], rows[child]) else { break }
                rows.swapAt(child, parent)
                child = parent
            }
            return
        }
        guard try precedes(candidate, rows[0]) else { return }
        rows[0] = candidate
        var parent = 0
        while 2 * parent + 1 < rows.count {
            var child = 2 * parent + 1
            if child + 1 < rows.count, try precedes(rows[child], rows[child + 1]) { child += 1 }
            guard try precedes(rows[parent], rows[child]) else { break }
            rows.swapAt(parent, child)
            parent = child
        }
    }
}
