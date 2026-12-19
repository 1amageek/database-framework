#if SQLITE
import Database
import DatabaseEngine
import DatabaseKit
import DatabaseRuntime
import DatabaseTypes
import TestSupport
import Testing

@Persistable
private struct Observation {
    #Directory<Observation>("observations")
    var id: String
    var observed: String
    var dates: [ClosedRange<Int32>]
    var labels: [String]
    var area: String
    var visible: Bool
    var point: GeographicPoint?
}

extension Observation: SelectionRecord {
    static func permitsSelection(in context: borrowing AuthorizationContext) -> Bool { true }
    static func permitsRead(of resource: borrowing Self, in context: borrowing AuthorizationContext) -> Bool { true }
    static func permitsQuery(_ query: borrowing SecurityQuery, in context: borrowing AuthorizationContext) -> Bool { true }
    static func permitsCreate(_ resource: borrowing Self, in context: borrowing AuthorizationContext) -> Bool { true }
    static func permitsUpdate(from resource: borrowing Self, to replacement: borrowing Self, in context: borrowing AuthorizationContext) -> Bool { false }
    static func permitsDelete(_ resource: borrowing Self, in context: borrowing AuthorizationContext) -> Bool { false }
    var selectionGroup: String { area }
    var selectionFlag: Bool { visible }
    init(id: String, order: String, intervals: [ClosedRange<Int32>], terms: [String],
         group: String, flag: Bool, point: GeographicPoint?) {
        self.init(id: id, observed: order, dates: intervals, labels: terms, area: group, visible: flag, point: point)
    }
}

@Persistable
private struct Posting {
    #Directory<Posting>("postings")
    var id: String
    var words: [Int64]
    var identifiers: [String]
}
extension Posting: SelectionBlock {}

@Suite(.timeLimit(.minutes(1)))
struct SpatialAdmissionTests {
    @Test func pageChargesBothStatementsAndRecovers() async throws {
        let database = try SQLiteTestDatabase(prefix: "spatial-admission")
        defer { database.remove() }
        let schema = try Schema(entities: [Posting.schemaEntity])
        let runtime = try DatabaseFrameworkRuntime.configuration(
            executionIdentity: .init(identifier: "observation", revision: 1),
            entityRuntimes: [DatabaseFrameworkRuntime.entity(Posting.self)])
        let container = try await DBContainer.open(for: schema, configuration: .file(database.path),
            runtimeConfiguration: runtime, security: .testingDisabled)
        defer { await container.shutdown() }
        let context = container.testBaseContext()
        let index = try ImmutableSelectionIndex<Observation, Posting>(revision: "first", blockSize: 64,
            order: Observation.fields.observed, intervals: Observation.fields.dates,
            facets: Observation.fields.labels, point: Observation.fields.point)
        let center = try GeographicPoint(latitude: 0, longitude: 0)
        let records = try (0..<120).map { n in
            let place = try GeographicPoint(latitude: 0, longitude: Double(n) / 100)
            return Observation(id: String(n), order: String(n), intervals: [1...10],
                terms: ["open"], group: "test", flag: true, point: place)
        }
        try await index.build(records, in: context)
        let distance = Observation.fields.point.distance(to: center)
        let selection = try index.plan(Query<Observation>().where(Observation.fields.dates.overlaps(1...1)).orderBy(distance))
        @Sendable func read(_ meter: DatabaseWorkMeter, offset: Int = 0) async throws -> (count: Int, ids: [String]) {
            try await context.withTransaction(configuration: .readOnly) { transaction in
                try await index.spatialPage(selection, offset: offset, limit: 30, in: transaction, workMeter: meter)
            }
        }
        let full = DatabaseWorkMeter(budget: .init(), monotonicClock: container.monotonicClock)
        let result = try await read(full)
        #expect(result.count == 120)
        #expect(result.ids == (0..<30).map(String.init))
        #expect(full.consumedRows == 30)
        #expect(full.consumedWorkUnits > 30)
        // Off the end, exactly the same aggregate runs without the ordered read.
        // Leave one additional block, independent of how the last block rounded.
        let aggregate = DatabaseWorkMeter(budget: .init(), monotonicClock: container.monotonicClock)
        let end = try await read(aggregate, offset: result.count)
        #expect(end.count == result.count && end.ids.isEmpty)
        let partial = aggregate.consumedWorkUnits + 16
        #expect(partial < full.consumedWorkUnits)
        print("Spatial page units", aggregate.consumedWorkUnits, full.consumedWorkUnits)
        for allowed in [1, partial] {
            let meter = DatabaseWorkMeter(budget: .init(maximumWorkUnits: allowed), monotonicClock: container.monotonicClock)
            do {
                _ = try await read(meter)
                Issue.record("Expected a metered rejection")
            } catch DatabaseWorkLimitError.maximumWorkUnits(let stage, _, _, _) {
                #expect(stage == (allowed == 1 ? .aggregateInput : .sortComparison))
            }
            print("Page allowance and admitted units", allowed, meter.consumedWorkUnits)
            #expect(meter.consumedWorkUnits <= allowed)
            #expect(meter.consumedRows == 0)
        }
        let next = try await read(DatabaseWorkMeter(budget: .init(), monotonicClock: container.monotonicClock))
        #expect(next.ids == result.ids)
    }
}
#endif
