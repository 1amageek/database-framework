import DatabaseKit
import DatabaseTypes
import StorageKit

/// Bounded primary-key reader for transaction scans and statement snapshots.
/// The continuation is a strict seek, even when the caller skips an initial offset.
struct ScalarScan {
    private let rows: ScalarRows
    private let meter: DatabaseWorkMeter?
    private let columns: [Int]
    private var remaining: Int
    private var offset: Int
    private var after: String?
    private var buffer: ArraySlice<[RelationPlan.Value]> = []

    init(rows: ScalarRows, after: Tuple?, limit: Int, offset: Int = 0, meter: DatabaseWorkMeter? = nil) throws {
        self.rows = rows
        self.meter = meter
        columns = Array(rows.layout.fields.indices)
        remaining = rows.initialRevision == nil ? 0 : limit
        self.offset = offset
        if let after {
            guard after.count == 1, case .string(let key) = try after.value(at: 0) else {
                throw RelationPlan.Failure.invalid
            }
            self.after = key
        }
    }

    mutating func next() async throws -> PersistedModel? {
        if buffer.isEmpty {
            guard remaining > 0 else { return nil }
            if Task.isCancelled { throw CancellationError() }
            let size = min(remaining, 256)
            let filters = after.map { [RelationPlan.Filter(0, .greater, .text($0))] } ?? []
            let action = RelationPlan.Action.select(fields: columns, limit: size)
            let page: [[RelationPlan.Value]]
            if let meter {
                let source = rows
                let skip = offset
                page = try await meter.withRelationWork(at: .storageRow) { work in
                    try await source.execute(action, filters: filters, offset: skip, work: work)
                }
            } else {
                page = try await rows.execute(action, filters: filters, offset: offset)
            }
            guard !page.isEmpty else { return nil }
            guard case .text(let key) = page.last?.first else { throw RelationPlan.Failure.corrupt }
            offset = 0
            remaining = page.count < size ? 0 : remaining - page.count
            after = key
            buffer = page[...]
        }
        return try rows.layout.decode(buffer.removeFirst(), columns: columns)
    }
}
