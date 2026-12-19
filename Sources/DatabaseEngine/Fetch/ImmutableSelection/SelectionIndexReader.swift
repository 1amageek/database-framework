import DatabaseKit
import DatabaseTypes

/// Transaction-scoped scratch space. The loader owns authorization and
/// budget accounting for both cached and physical point reads.
public struct SelectionIndexReader<Model: Persistable, Block: SelectionBlock>: Sendable where Model.ID == String {
    typealias Index = ImmutableSelectionIndex<Model, Block>
    private static var maximumDatePathLength: Int { "dates".utf8.count + Int32.bitWidth }
    private let index: Index
    private let load: @Sendable (String) async throws -> Block?
    private let retainsDateNodes: Bool
    private var identifierBlocks: [Int: [String]] = [:]
    private var dateNodes: [String: [Int64]] = [:]
    public private(set) var reads = 0

    public init(index: ImmutableSelectionIndex<Model, Block>, retainsDateNodes: Bool = false,
                load: @escaping @Sendable (String) async throws -> Block?) {
        self.index = index
        self.load = load
        self.retainsDateNodes = retainsDateNodes
    }

    private mutating func fetch(_ suffix: String) async throws -> Block? {
        reads += 1
        let key = index.key(suffix)
        let block = try await load(key)
        if let block, block.id != key { throw SelectionIndexError.incompleteIndex }
        return block
    }

    public mutating func facet(_ tag: String) async throws -> OrderedMembership? {
        guard let block = try await fetch("facet:" + tag) else { return nil }
        return try OrderedMembership(validating: block.words)
    }

    private mutating func manifest() async throws -> (size: Int, cells: [String]) {
        guard let seal = try await fetch("sealed-v4"), seal.words.count == 1,
              let size = Int(exactly: seal.words[0]), size >= 0 else { throw SelectionIndexError.incompleteIndex }
        return (size, seal.identifiers)
    }

    public mutating func count() async throws -> Int { try await manifest().size }

    /// A caller-owned reuse pool may supply the exact unfiltered membership
    /// for this generation and interval. Facets remain part of this plan.
    public mutating func membership(_ query: IndexedSelection<Model>,
                                    active: OrderedMembership? = nil) async throws -> OrderedMembership {
        guard index.intervals == query.intervals, index.facets == query.facets, index.point == query.point,
              let interval = query.range else { throw SelectionIndexError.unsupportedQuery }
        var matches: OrderedMembership
        if let active { matches = active }
        else { matches = try await dates(interval, path: "dates") }
        for term in query.terms where matches.count > 0 {
            guard let included = try await facet(term) else { return OrderedMembership() }
            matches.intersect(included)
        }
        return matches
    }

    public mutating func matching(_ query: IndexedSelection<Model>,
        reuse: (@Sendable () async throws -> OrderedMembership)? = nil
    ) async throws -> (groups: [OrderedMembership], size: Int) {
        let seal = try await manifest()
        guard let interval = query.range, index.intervals == query.intervals,
              index.facets == query.facets, index.point == query.point else { throw SelectionIndexError.unsupportedQuery }
        var matches = OrderedMembership()
        if seal.size > 0 && !interval.isEmpty {
            if let reuse { matches = try await reuse() }
            else { matches = try await membership(query) }
        }
        let groups: [OrderedMembership]
        if matches.count > 0 && (query.center != nil || query.bounds != nil) {
            groups = try await locations(query, cells: seal.cells, matching: matches)
        } else { groups = [matches] }
        guard groups.reduce(0, { $0 + $1.count }) <= seal.size else { throw SelectionIndexError.incompleteIndex }
        return (groups, seal.size)
    }

    public mutating func page(_ groups: [OrderedMembership], size: Int, offset: Int, limit: Int) async throws -> [String] {
        guard offset >= 0, limit > 0, limit <= index.blockSize else { throw SelectionIndexError.unsupportedQuery }
        let positions = groups.page(offset: offset, limit: limit)
        return try await identifiers(at: positions, size: size)
    }

    private mutating func dateNode(at path: String) async throws -> [Int64] {
        if let cached = dateNodes[path] { return cached }
        guard let posting = try await fetch(path) else { throw SelectionIndexError.incompleteIndex }
        if posting.identifiers.isEmpty {
            if retainsDateNodes { dateNodes[path] = posting.words }
            return posting.words
        }
        let nodes = try Self.datePage(posting, path: path)
        guard let root = nodes[path] else { throw SelectionIndexError.incompleteIndex }
        for (key, data) in nodes {
            guard dateNodes.updateValue(data, forKey: key) == nil else { throw SelectionIndexError.incompleteIndex }
        }
        return root
    }

    public static func datePage(_ posting: Block, path: String) throws -> [String: [Int64]] {
        guard posting.identifiers.first == "", posting.words.count <= Index.datePageWords,
              posting.identifiers.count < 1 << Index.datePageLevels else {
            throw SelectionIndexError.incompleteIndex
        }
        var nodes: [String: [Int64]] = [:]
        var offset = 0
        for suffix in posting.identifiers {
            let key = path + suffix
            guard suffix.utf8.count < Index.datePageLevels,
                  suffix.utf8.allSatisfy({ $0 == 48 || $0 == 49 }), key.utf8.count <= Self.maximumDatePathLength,
                  nodes[key] == nil, offset < posting.words.count,
                  let length = Int(exactly: posting.words[offset]), length >= 4,
                  length < posting.words.count - offset else { throw SelectionIndexError.incompleteIndex }
            if let edge = suffix.last {
                guard let parent = nodes[String(key.dropLast())], parent[2] & (edge == "0" ? 1 : 2) != 0 else {
                    throw SelectionIndexError.incompleteIndex
                }
            }
            offset += 1
            nodes[key] = Array(posting.words[offset..<(offset + length)])
            offset += length
        }
        guard offset == posting.words.count else { throw SelectionIndexError.incompleteIndex }
        return nodes
    }

    public mutating func identifiers(at positions: [Int], size: Int) async throws -> [String] {
        var ids: [String] = []
        for ordinal in positions {
            let block = ordinal / index.blockSize
            let slot = ordinal % index.blockSize
            if identifierBlocks[block] == nil {
                identifierBlocks[block] = try await fetch("ids:\(block)")?.identifiers
            }
            guard ordinal >= 0, ordinal < size, let values = identifierBlocks[block], values.indices.contains(slot) else {
                throw SelectionIndexError.incompleteIndex
            }
            ids.append(values[slot])
        }
        return ids
    }

    private mutating func dates(_ range: Range<Int>, path: String) async throws -> OrderedMembership {
        let data = try await dateNode(at: path)
        guard data.count >= 4,
              let start = Int(exactly: data[0]), let end = Int(exactly: data[1]),
              start >= Int(Int32.min), start < end, end <= Int(Int32.max), (0...3).contains(data[2]),
              let length = Int(exactly: data[3]), length >= 0, length <= data.count - 4,
              path.utf8.count <= Self.maximumDatePathLength else { throw SelectionIndexError.incompleteIndex }
        if !range.overlaps(start..<end) { return OrderedMembership() }
        if data[2] == 0 || (range.lowerBound <= start && range.upperBound >= end) {
            return try OrderedMembership(validating: Array(data.dropFirst(4 + length)))
        }
        var matches = try OrderedMembership(validating: Array(data[4..<(4 + length)]))
        let middle = Int((Int64(start) + Int64(end) + 4_294_967_296) / 2 - 2_147_483_648)
        if data[2] & 1 != 0 && range.lowerBound < middle {
            let child = try await dates(range, path: path + "0")
            matches.formUnion(child)
        }
        if data[2] & 2 != 0 && range.upperBound > middle {
            let child = try await dates(range, path: path + "1")
            matches.formUnion(child)
        }
        return matches
    }

    private mutating func locations(_ query: IndexedSelection<Model>, cells: [String],
                            matching: OrderedMembership) async throws -> [OrderedMembership] {
        var groups: [Double: OrderedMembership] = [:]
        let center = query.center
        let radius = query.radius
        for cell in cells {
            let coordinates = cell.split(separator: ":")
            let span: Double
            if coordinates.count == 2 { span = 1 }
            else if coordinates.count == 3, coordinates[2] == String(Index.regionSpan) {
                span = Double(Index.regionSpan)
            } else { throw SelectionIndexError.incompleteIndex }
            guard let y = Double(coordinates[0]), let x = Double(coordinates[1]),
                  y.isFinite, x.isFinite, y <= 90, y + span >= -90, x <= 180, x + span >= -180 else {
                throw SelectionIndexError.incompleteIndex
            }
            if let center, let radius,
               !GeographicDistance.mayIntersect(center: center, radius: radius,
                   latitude: y...(y + span), longitude: x...(x + span)) { continue }
            if let box = query.bounds {
                if y > box[3] || y + span < box[1] { continue }
                if box[0] <= box[2] && (x > box[2] || x + span < box[0]) { continue }
            }
            guard let data = try await fetch("cell:" + cell)?.words, !data.isEmpty else { throw SelectionIndexError.incompleteIndex }
            var cursor = 0
            while cursor < data.count {
                guard data.count - cursor >= 3, let length = Int(exactly: data[cursor + 2]),
                      length > 0, length <= data.count - cursor - 3 else { throw SelectionIndexError.incompleteIndex }
                let lat = Double(bitPattern: UInt64(bitPattern: data[cursor]))
                let lon = Double(bitPattern: UInt64(bitPattern: data[cursor + 1]))
                cursor += 3
                defer { cursor += length }
                if let box = query.bounds {
                    let inside = box[0] <= box[2] ? lon >= box[0] && lon <= box[2] : lon >= box[0] || lon <= box[2]
                    if !inside || lat < box[1] || lat > box[3] { continue }
                }
                let location = try GeographicPoint(latitude: lat, longitude: lon)
                var distance = 0.0
                if let center {
                    distance = GeographicDistance.meters(from: center, to: location)
                    if let radius, distance > radius.meters { continue }
                }
                var members = try OrderedMembership(validating: Array(data[cursor..<(cursor + length)]))
                members.intersect(matching)
                if members.count > 0 { groups[distance, default: .init()].formUnion(members) }
            }
        }
        return groups.keys.sorted().compactMap { groups[$0] }
    }
}
