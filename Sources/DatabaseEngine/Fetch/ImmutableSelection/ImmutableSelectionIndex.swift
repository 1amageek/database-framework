import DatabaseKit
import DatabaseTypes

/// One complete generation per store. The native record and its derived
/// access paths are built together before the generation can be read.
public struct ImmutableSelectionIndex<Model: Persistable, Block: SelectionBlock>: Sendable where Model.ID == String {
    let order: FieldIdentity
    let intervals: FieldIdentity
    let facets: FieldIdentity
    let point: FieldIdentity
    let revision: String
    let blockSize: Int
    static var datePageLevels: Int { 4 }
    static var datePageWords: Int { 1024 }
    static var regionSpan: Int { 4 }

    public init(revision: String, blockSize: Int, order: Field<Model, String>,
                intervals: Field<Model, [ClosedRange<Int32>]>, facets: Field<Model, [String]>,
                point: Field<Model, GeographicPoint?>) throws {
        guard !revision.isEmpty, !revision.contains("|"), (1...1024).contains(blockSize) else {
            throw SelectionIndexError.invalidEntry
        }
        self.revision = revision
        self.blockSize = blockSize
        self.order = order.identity
        self.intervals = intervals.identity
        self.facets = facets.identity
        self.point = point.identity
    }

    func key(_ suffix: String) -> String { revision + "|" + suffix }

    public func count(in transaction: DatabaseTransaction) async throws -> Int {
        let block = try await transaction.fetch(Block.self, identifiedBy: key("sealed-v4"), consistency: .snapshot)
        guard let block, block.words.count == 1, let count = Int(exactly: block.words[0]), count >= 0 else {
            throw SelectionIndexError.incompleteIndex
        }
        return count
    }

    /// Only the publisher has creation rights. A partial batch never writes the seal.
    public func build(_ entries: [Model], in context: DatabaseContext) async throws where Model: SelectionRecord {
        var seen = Set<String>()
        var ranked = [(model: Model, order: String)]()
        ranked.reserveCapacity(entries.count)
        for entry in entries {
            guard !entry.id.isEmpty, case .string(let value) = try entry.persistedFieldValue(for: order),
                  seen.insert(entry.id).inserted else { throw SelectionIndexError.invalidEntry }
            ranked.append((entry, value))
        }
        ranked.sort {
            $0.order == $1.order ? $0.model.id.utf8.lexicographicallyPrecedes($1.model.id.utf8) : $0.order < $1.order
        }
        let ordered = ranked.lazy.map { $0.model }
        var dates: [Range<Int>: OrderedMembership] = [:]
        var filters: [String: OrderedMembership] = [:]
        var places: [GeographicPoint: OrderedMembership] = [:]
        var postings = [Block]()
        for (index, entry) in ordered.enumerated() {
            guard case .array(let spans) = try entry.persistedFieldValue(for: intervals), !spans.isEmpty,
                  case .array(let values) = try entry.persistedFieldValue(for: facets) else {
                throw SelectionIndexError.invalidEntry
            }
            for span in spans {
                guard case .object(let bounds) = span, case .int32(let first) = bounds["lower"],
                      case .int32(let last) = bounds["upper"], first <= last, last < Int32.max else {
                    throw SelectionIndexError.invalidEntry
                }
                dates[Int(first)..<(Int(last) + 1), default: .init()].insert(index)
            }
            for value in values {
                guard case .string(let tag) = value else { throw SelectionIndexError.invalidEntry }
                filters[tag, default: .init()].insert(index)
            }
            switch try entry.persistedFieldValue(for: point) {
            case .geographicPoint(let location): places[location, default: .init()].insert(index)
            case .null, nil: break
            default: throw SelectionIndexError.invalidEntry
            }
        }
        for start in stride(from: 0, to: ordered.count, by: blockSize) {
            let ids = ordered[start...].prefix(blockSize).map { $0.id }
            postings.append(Block(id: key("ids:\(start / blockSize)"), words: [], identifiers: Array(ids)))
        }
        for (filter, matches) in filters {
            postings.append(Block(id: key("facet:" + filter), words: matches.encoded, identifiers: []))
        }
        var cells: [String: [Int64]] = [:]
        var regions: [String: Set<String>] = [:]
        for (point, members) in places {
            let cell = "\(Int(point.latitude.rounded(.down))):\(Int(point.longitude.rounded(.down)))"
            let span = Double(Self.regionSpan)
            let south = Int((point.latitude / span).rounded(.down)) * Self.regionSpan
            let west = Int((point.longitude / span).rounded(.down)) * Self.regionSpan
            regions["\(south):\(west):\(Self.regionSpan)", default: []].insert(cell)
            let bits = members.encoded
            cells[cell, default: []].append(contentsOf: [
                Int64(bitPattern: point.latitude.bitPattern), Int64(bitPattern: point.longitude.bitPattern), Int64(bits.count)
            ])
            cells[cell, default: []].append(contentsOf: bits)
        }
        // Group sparse neighbors only. Dense regions retain fine-grained pruning.
        for (region, keys) in regions where keys.count > 1 {
            let count = keys.reduce(0) { $0 + (cells[$1]?.count ?? 0) }
            guard count <= Self.datePageWords else { continue }
            var combined: [Int64] = []
            combined.reserveCapacity(count)
            for key in keys.sorted() {
                guard let data = cells.removeValue(forKey: key) else { throw SelectionIndexError.invalidEntry }
                combined.append(contentsOf: data)
            }
            cells[region] = combined
        }
        for (cell, data) in cells {
            postings.append(Block(id: key("cell:" + cell), words: data, identifiers: []))
        }
        indexDates(dates, path: "dates", into: &postings)
        // A single claim fences all revisions before the first model batch.
        try await context.withTransaction(configuration: .batch) { transaction in
            let existing = try await transaction.fetch(Block.self, identifiedBy: "building", consistency: .serializable)
            guard existing == nil else { throw SelectionIndexError.occupiedStore }
            try await transaction.withSelection(Model.self, owner: Block.self, revision: revision, limit: 1, creating: true) { relation in
                try await relation.create()
            }
            let claim = Block(id: "building", words: [], identifiers: [revision])
            try await transaction.save(claim, precondition: .notExists)
        }
        // The manifest is committed last, and is required even for an empty revision.
        postings.append(Block(id: key("sealed-v4"), words: [Int64(ordered.count)],
                                              identifiers: cells.keys.sorted()))
        for start in stride(from: 0, to: ordered.count, by: 32) {
            let batch = ranked[start...].prefix(32)
            try await context.withTransaction(configuration: .batch) { transaction in
                let records = batch.map { $0.model }
                try await transaction.withSelection(Model.self, owner: Block.self, revision: revision, limit: records.count,
                                                     inserting: records) { relation in
                    for (offset, model) in records.enumerated() {
                        try await relation.insert(model, at: start + offset, index: self)
                    }
                }
            }
        }
        for start in stride(from: 0, to: postings.count, by: 32) {
            let batch = postings[start...].prefix(32)
            try await context.withTransaction(configuration: .batch) { transaction in
                for record in batch { try await transaction.save(record, precondition: .notExists) }
            }
        }
    }

    /// All matches answer a fully covered node. Only the two boundary paths
    /// require refinement. Spanning events are included at their parent.
    private func indexDates(_ groups: [Range<Int>: OrderedMembership], path: String, page: Int? = nil, depth: Int = 0,
                            into result: inout [Block]) {
        guard let start = groups.keys.map({ $0.lowerBound }).min(), let end = groups.keys.map({ $0.upperBound }).max() else { return }
        let middle = Int((Int64(start) + Int64(end) + 4_294_967_296) / 2 - 2_147_483_648)
        var all = OrderedMembership(), full = OrderedMembership()
        var left: [Range<Int>: OrderedMembership] = [:], right: [Range<Int>: OrderedMembership] = [:]
        for (span, members) in groups {
            all.formUnion(members)
            if span.lowerBound == start && span.upperBound == end {
                full.formUnion(members)
                continue
            }
            if span.lowerBound < middle {
                left[span.lowerBound..<min(span.upperBound, middle), default: .init()].formUnion(members)
            }
            if span.upperBound > middle {
                right[max(span.lowerBound, middle)..<span.upperBound, default: .init()].formUnion(members)
            }
        }
        let flags: Int64 = (left.isEmpty ? 0 : 1) + (right.isEmpty ? 0 : 2)
        let common = flags == 0 ? [] : full.encoded
        let header = [Int64(start), Int64(end), flags, Int64(common.count)]
        let words = header + common + all.encoded
        let owner: Int
        let level: Int
        // Group only adjacent descendants. A large posting retains its own storage key.
        if let page, depth < Self.datePageLevels,
           result[page].words.count + words.count + 2 <= Self.datePageWords {
            if result[page].identifiers.isEmpty {
                let length = result[page].words.count
                result[page].identifiers = [""]
                result[page].words.insert(Int64(length), at: 0)
            }
            result[page].identifiers.append(String(path.suffix(depth)))
            result[page].words.append(Int64(words.count))
            result[page].words.append(contentsOf: words)
            owner = page
            level = depth
        } else {
            owner = result.count
            level = 0
            result.append(Block(id: key(path), words: words, identifiers: []))
        }
        indexDates(left, path: path + "0", page: owner, depth: level + 1, into: &result)
        indexDates(right, path: path + "1", page: owner, depth: level + 1, into: &result)
    }
}
