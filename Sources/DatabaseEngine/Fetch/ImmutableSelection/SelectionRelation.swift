import StorageKit
import DatabaseKit
import DatabaseTypes

struct SelectionRelation: Sendable {
    typealias Value = RelationPlan.Value
    typealias Filter = RelationPlan.Filter
    static var records: RelationPlan.Table {
        .init(101, columns: [.integer, .text, .text, .text, .integer, .optionalReal, .optionalReal])
    }
    static var intervals: RelationPlan.Table { .init(102, columns: [.integer, .integer, .integer, .integer], parent: 101) }
    static var terms: RelationPlan.Table { .init(103, columns: [.integer, .integer, .text], parent: 101) }
    let scope: String
    let storage: any TransactionAccess

    @discardableResult
    func run(_ table: RelationPlan.Table, _ action: RelationPlan.Action,
             _ filters: [Filter] = [], _ matching: [RelationPlan.Match] = [], ownerKeys: [Int64]? = nil,
             spatial: RelationPlan.Spatial? = nil, offset: Int = 0, work: RelationWork? = nil) async throws -> [[Value]] {
        if Task.isCancelled { throw CancellationError() }
        return try await storage.executeRelation(.init(scope: scope, table: table, action: action,
                                                      filters: filters, matching: matching, ownerKeys: ownerKeys,
                                                      spatial: spatial, offset: offset, work: work))
    }

    func create() async throws {
        try await run(Self.records, .create(unique: [1], indexes: [[3, 0], [4, 0], [5, 6, 0]]))
        // Correlation fixes the owner before testing its endpoints. A leading
        // date range would re-scan other owners for every selected rank.
        try await run(Self.intervals, .create(unique: [], indexes: [[0, 3, 2]]))
        try await run(Self.terms, .create(unique: [], indexes: [[2, 0]]))
        guard try await run(Self.records, .count) == [[.integer(0)]] else { throw SelectionIndexError.occupiedStore }
    }

    func insert<Model: SelectionRecord, Block: SelectionBlock>(_ model: Model, at rank: Int,
        index: ImmutableSelectionIndex<Model, Block>) async throws {
        guard case .string(let order) = try model.persistedFieldValue(for: index.order),
              case .array(let ranges) = try model.persistedFieldValue(for: index.intervals),
              case .array(let terms) = try model.persistedFieldValue(for: index.facets),
              !ranges.isEmpty, ranges.count <= 4096, terms.count <= 4096 else { throw SelectionIndexError.invalidEntry }
        let key = Value.integer(Int64(rank))
        var lat = Value.null, lon = Value.null
        if case .geographicPoint(let coordinate) = try model.persistedFieldValue(for: index.point) {
            lat = .real(coordinate.latitude)
            lon = .real(coordinate.longitude)
        }
        try await run(Self.records, .insert([key, .text(model.id), .text(order), .text(model.selectionGroup),
                                            .integer(model.selectionFlag ? 1 : 0), lat, lon]))
        for (position, interval) in ranges.enumerated() {
            guard case .object(let values) = interval, case .int32(let first) = values["lower"],
                  case .int32(let last) = values["upper"], first <= last else { throw SelectionIndexError.invalidEntry }
            try await run(Self.intervals, .insert([key, .integer(Int64(position)), .integer(Int64(first)), .integer(Int64(last))]))
        }
        for (position, term) in terms.enumerated() {
            guard case .string(let tag) = term else { throw SelectionIndexError.invalidEntry }
            try await run(Self.terms, .insert([key, .integer(Int64(position)), .text(tag)]))
        }
    }

    func records<Model: SelectionRecord>(_ type: Model.Type, after rank: Int, limit: Int) async throws -> [Model] {
        let parents = try await run(Self.records, .select(fields: [0,1,2,3,4,5,6], limit: limit),
                                    [.init(0, .greater, .integer(Int64(rank)))])
        var models = [Model]()
        for row in parents {
            guard case .integer(let position) = row[0], position == Int64(rank + 1 + models.count),
                  case .text(let id) = row[1], case .text(let order) = row[2], case .text(let group) = row[3],
                  case .integer(let flag) = row[4], flag == 0 || flag == 1 else { throw SelectionIndexError.invalidEntry }
            let point: GeographicPoint?
            switch (row[5], row[6]) {
            case (.null, .null): point = nil
            case (.real(let lat), .real(let lon)):
                point = try GeographicPoint(latitude: lat,
                                            longitude: lon)
            default: throw SelectionIndexError.invalidEntry
            }
            let owner = [Filter(0, .equal, row[0])]
            let spans = try await run(Self.intervals, .select(fields: [1,2,3], limit: 4096), owner)
            let tags = try await run(Self.terms, .select(fields: [1,2], limit: 4096), owner)
            var intervals = [ClosedRange<Int32>]()
            var terms = [String]()
            for span in spans {
                guard span[0] == .integer(Int64(intervals.count)), case .integer(let first) = span[1],
                      case .integer(let last) = span[2], let lower = Int32(exactly: first),
                      let upper = Int32(exactly: last), lower <= upper else { throw SelectionIndexError.invalidEntry }
                intervals.append(lower...upper)
            }
            guard !intervals.isEmpty else { throw SelectionIndexError.invalidEntry }
            for tag in tags {
                guard tag[0] == .integer(Int64(terms.count)), case .text(let text) = tag[1]
                else { throw SelectionIndexError.invalidEntry }
                terms.append(text)
            }
            models.append(Model(id: id, order: order, intervals: intervals, terms: terms, group: group,
                                flag: flag == 1, point: point))
        }
        return models
    }
}
