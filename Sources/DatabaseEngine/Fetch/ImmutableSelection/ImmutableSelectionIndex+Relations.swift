import DatabaseKit
import StorageKit

extension ImmutableSelectionIndex where Model: SelectionRecord {
    /// Read the authority in bounded batches for export or offline verification.
    public func records(after rank: Int, limit: Int, in transaction: DatabaseTransaction) async throws -> [Model] {
        let size = try await count(in: transaction)
        guard rank >= -1, rank < size || (rank == -1 && size == 0), limit > 0, limit <= blockSize
        else { throw SelectionIndexError.unsupportedQuery }
        let result = try await transaction.withSelection(Model.self, owner: Block.self, revision: revision, limit: limit) { relation in
            try await relation.records(Model.self, after: rank, limit: limit)
        }
        guard result.count == min(limit, size - rank - 1) else { throw SelectionIndexError.incompleteIndex }
        return result
    }

    /// The rank is unique and immutable for a sealed generation. Count and
    /// seek run in the same transaction and correlate both interval bounds.
    public func page(_ query: IndexedSelection<Model>, after rank: Int, limit: Int,
                     in transaction: DatabaseTransaction) async throws -> (count: Int, ids: [String], ranks: [Int]) {
        guard query.intervals == intervals, query.facets == facets, query.point == point,
              query.center == nil, query.bounds == nil, let range = query.range, !range.isEmpty,
              limit > 0, limit <= blockSize, rank >= -1 else { throw SelectionIndexError.unsupportedQuery }
        let size = try await count(in: transaction)
        guard rank < size else { throw SelectionIndexError.unsupportedQuery }
        return try await transaction.withSelection(Model.self, owner: Block.self, revision: revision, limit: limit) { relation in
            let matches = predicates(range, requiring: query.terms)
            let total = try await relation.run(SelectionRelation.records, .count, [], matches)
            guard total.count == 1, case .integer(let count) = total[0][0], count >= 0, count <= size
            else { throw SelectionIndexError.incompleteIndex }
            let rows = try await relation.run(SelectionRelation.records, .select(fields: [0, 1], limit: limit),
                                              [.init(0, .greater, .integer(Int64(rank)))], matches)
            var ids = [String]()
            var positions = [Int]()
            for row in rows {
                guard case .integer(let key) = row[0], key > (positions.last ?? rank), key < size,
                      case .text(let id) = row[1] else { throw SelectionIndexError.incompleteIndex }
                ids.append(id)
                positions.append(Int(key))
            }
            return (Int(count), ids, positions)
        }
    }

    /// Offset is relative to the exact ordering of this sealed generation.
    public func spatialPage(_ query: IndexedSelection<Model>, offset: Int, limit: Int,
                            in transaction: DatabaseTransaction, workMeter: DatabaseWorkMeter? = nil) async throws -> (count: Int, ids: [String]) {
        guard query.intervals == intervals, query.facets == facets, query.point == point,
              query.center != nil || query.bounds != nil, let range = query.range, !range.isEmpty,
              limit > 0, limit <= blockSize, offset >= 0 else { throw SelectionIndexError.unsupportedQuery }
        let meter: DatabaseWorkMeter
        if let workMeter { meter = workMeter } else { meter = await transaction.selectionMeter() }
        try meter.checkpoint(at: .indexScan)
        let size = try await count(in: transaction)
        let spatial = RelationPlan.Spatial(latitude: 5, longitude: 6,
            center: query.center.map { ($0.latitude, $0.longitude) },
            radius: query.radius?.meters, bounds: query.bounds)
        return try await transaction.withSelection(Model.self, owner: Block.self, revision: revision, limit: limit) { relation in
            let matches = predicates(range, requiring: query.terms)
            let total = try await meter.withRelationWork(at: .aggregateInput) { work in
                try await relation.run(SelectionRelation.records, .count, [], matches, spatial: spatial, work: work)
            }
            guard total.count == 1, total[0].count == 1, case .integer(let count) = total[0][0],
                  count >= 0, count <= size else { throw SelectionIndexError.incompleteIndex }
            guard offset < count else { return (Int(count), []) }
            let rows = try await meter.withRelationWork(at: .sortComparison) { work in
                try await relation.run(SelectionRelation.records, .select(fields: [0, 1], limit: limit),
                                              [], matches, spatial: spatial, offset: offset, work: work)
            }
            guard rows.count == min(limit, Int(count) - offset) else { throw SelectionIndexError.incompleteIndex }
            try meter.recordOutputRows(UInt32(rows.count))
            var ids = [String]()
            for row in rows {
                guard row.count == 2, case .integer(let rank) = row[0], rank >= 0, rank < size,
                      case .text(let id) = row[1], !id.isEmpty, !ids.contains(id)
                else { throw SelectionIndexError.incompleteIndex }
                ids.append(id)
            }
            return (Int(count), ids)
        }
    }

    private func predicates(_ range: Range<Int>, requiring terms: [String]) -> [RelationPlan.Match] {
        var matches = [RelationPlan.Match(SelectionRelation.intervals, where: [
                .init(2, .atMost, .integer(Int64(range.upperBound - 1))),
                .init(3, .atLeast, .integer(Int64(range.lowerBound)))
            ])]
        for term in terms {
            matches.append(.init(SelectionRelation.terms, where: [.init(2, .equal, .text(term))]))
        }
        return matches
    }

    /// Use the immutable rank index for the aggregate and cursor. Seek only
    /// the selected rank window and require exact agreement before delivery.
    public func identifiers(_ query: IndexedSelection<Model>, at ranks: [Int],
                            in transaction: DatabaseTransaction) async throws -> [String] {
        guard query.intervals == intervals, query.facets == facets, query.point == point,
              let range = query.range, !range.isEmpty,
              ranks.count <= blockSize else { throw SelectionIndexError.unsupportedQuery }
        guard !ranks.isEmpty else { return [] }
        let size = try await count(in: transaction)
        guard ranks.allSatisfy({ $0 >= 0 && $0 < size }), Set(ranks).count == ranks.count else {
            throw SelectionIndexError.unsupportedQuery
        }
        let spatial: RelationPlan.Spatial? = query.center != nil || query.bounds != nil
            ? .init(latitude: 5, longitude: 6, center: query.center.map { ($0.latitude, $0.longitude) },
                    radius: query.radius?.meters, bounds: query.bounds) : nil
        return try await transaction.withSelection(Model.self, owner: Block.self, revision: revision,
                                                    limit: ranks.count) { relation in
            let rows = try await relation.run(SelectionRelation.records, .select(fields: [0, 1], limit: ranks.count),
                [], predicates(range, requiring: query.terms), ownerKeys: ranks.map { Int64($0) }, spatial: spatial)
            guard rows.count == ranks.count else { throw SelectionIndexError.incompleteIndex }
            var identifiers = [Int64:String]()
            for row in rows {
                guard row.count == 2, case .integer(let rank) = row[0], case .text(let id) = row[1],
                      !id.isEmpty, identifiers.updateValue(id, forKey: rank) == nil else {
                    throw SelectionIndexError.incompleteIndex
                }
            }
            return try ranks.map { rank in
                guard let id = identifiers[Int64(rank)] else { throw SelectionIndexError.incompleteIndex }
                return id
            }
        }
    }
}
