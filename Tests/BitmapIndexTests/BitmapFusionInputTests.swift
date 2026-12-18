import DatabaseTypes
import DatabaseKit
import StorageKit
import TestSupport
import Testing

@testable import DatabaseEngine
@testable import BitmapIndex

@Persistable
private struct BitmapFusionInputItem {
    var id: String
    var status: String
}

@Persistable
private struct BitmapFusionExecutionItem {
    #Index(
        .bitmap(
            name: "bitmap_fusion_status",
            field: \BitmapFusionExecutionItem.status
        )
    )

    var id: String
    var status: String
    var region: String
    var priority: Int64
}

@Persistable
private struct BitmapFusionInt32Item {
    var id: String
    var value: Int32
}

@Suite("Bitmap Fusion input")
struct BitmapFusionInputTests {
    @Test("Bitmap lowers eligibility without claiming score ownership")
    func lowersToCanonicalInput() throws {
        let input = try Bitmap(
            BitmapFusionInputItem.fields.status,
            in: ["active", "pending"]
        )
        .index(named: "status_bitmap")
        .limit(8)
        .fusionInput

        #expect(input.scoring == nil)
        #expect(input.requirement == .unrestricted)
        #expect(input.limit == 8)
        guard case .index(let source) = input.operation else {
            Issue.record("Bitmap must lower to an index operation")
            return
        }
        #expect(source.selection == .named(
            name: "status_bitmap",
            type: .bitmap
        ))
        #expect(source.referencedFields == [
            BitmapFusionInputItem.fields.status.identity,
        ])
        #expect(source.parameters[BitmapReadParameter.fieldName] == .string(
            "status"
        ))
        #expect(source.parameters[BitmapReadParameter.operation] == .string(
            BitmapReadParameter.inOperation
        ))
        #expect(source.parameters[BitmapReadParameter.values] == .array([
            .string("active"),
            .string("pending"),
        ]))
    }

    @Test("Bitmap preserves persisted integer widths")
    func preservesIntegerWidths() throws {
        let input = try Bitmap(
            BitmapFusionInt32Item.fields.value,
            equals: Int32(7)
        ).fusionInput
        guard case .index(let source) = input.operation else {
            Issue.record("Bitmap must lower to an index operation")
            return
        }
        #expect(source.parameters[BitmapReadParameter.values] == .array([
            .int32(7),
        ]))
    }

    @Test("Bitmap physical validation rejects non-canonical contracts")
    func validatesPhysicalContract() throws {
        let entity = try BitmapFusionExecutionItem.schemaEntity
        let descriptor = try #require(entity.indexes.first)
        let input = try Bitmap(
            BitmapFusionExecutionItem.fields.status,
            equals: "active"
        ).fusionInput
        guard case .index(let source) = input.operation else {
            Issue.record("Bitmap must lower to an index operation")
            return
        }
        let executor = BitmapFusionIndexReadExecutor()
        try executor.validate(
            FusionIndexValidationRequest(
                source: source,
                scoring: nil,
                descriptor: descriptor
            )
        )

        var unknown = source.parameters
        unknown["unknown"] = .bool(true)
        #expect {
            try executor.validate(
                FusionIndexValidationRequest(
                    source: FusionIndexSource(
                        selection: source.selection,
                        referencedFields: source.referencedFields,
                        parameters: unknown
                    ),
                    scoring: nil,
                    descriptor: descriptor
                )
            )
        } throws: { error in
            error as? FusionExecutionError == .invalidIndexInput(
                indexType: .bitmap,
                parameter: "unknown"
            )
        }

        #expect {
            try executor.validate(
                FusionIndexValidationRequest(
                    source: source,
                    scoring: .position,
                    descriptor: descriptor
                )
            )
        } throws: { error in
            error as? FusionExecutionError == .invalidIndexInput(
                indexType: .bitmap,
                parameter: "scoring"
            )
        }
    }

    @Test("Bitmap executes unrestricted and candidate-restricted Fusion")
    func executesUnrestrictedAndRestrictedFusion() async throws {
        let container = try await makeContainer()
        defer { await container.shutdown() }
        let context = container.testBaseContext()
        for item in [
            BitmapFusionExecutionItem(
                id: "active-high",
                status: "active",
                region: "north",
                priority: 30
            ),
            BitmapFusionExecutionItem(
                id: "active-low",
                status: "active",
                region: "south",
                priority: 10
            ),
            BitmapFusionExecutionItem(
                id: "pending-middle",
                status: "pending",
                region: "north",
                priority: 20
            ),
            BitmapFusionExecutionItem(
                id: "inactive-top",
                status: "inactive",
                region: "north",
                priority: 100
            ),
        ] {
            try context.insert(item)
        }
        try await context.save()
        let activeBitmap = try await bitmapSnapshot(
            for: "active",
            context: context,
            container: container
        )
        #expect(activeBitmap.cardinality == 2)
        #expect(activeBitmap.identifiers.count == 2)

        let active = try Bitmap(
            BitmapFusionExecutionItem.fields.status,
            equals: "active"
        )
        let unrestricted = try await context.execute(
            FusionQuery<BitmapFusionExecutionItem> {
                active
                Rank(BitmapFusionExecutionItem.fields.priority)
            }
        )
        #expect(unrestricted.results.map(\.item.id) == [
            "active-high",
            "active-low",
        ])

        let activeOrPending = try Bitmap(
            BitmapFusionExecutionItem.fields.status,
            in: ["active", "pending"]
        )
        let unrestrictedUnion = try await context.execute(
            FusionQuery<BitmapFusionExecutionItem> {
                activeOrPending
                Rank(BitmapFusionExecutionItem.fields.priority)
            }
        )
        #expect(unrestrictedUnion.results.map(\.item.id) == [
            "active-high",
            "pending-middle",
            "active-low",
        ])

        let north = try Filter(
            BitmapFusionExecutionItem.fields.region,
            equals: "north"
        )
        let restricted = try await context.execute(
            FusionQuery<BitmapFusionExecutionItem> {
                north
                activeOrPending
                Rank(BitmapFusionExecutionItem.fields.priority)
            }
        )
        #expect(restricted.results.map(\.item.id) == [
            "active-high",
            "pending-middle",
        ])
    }

    @Test("Bitmap canonical execution uses the retained regular model path")
    func executesCanonicalRegularRead() async throws {
        let container = try await makeContainer()
        defer { await container.shutdown() }
        let context = container.testBaseContext()
        try context.insert(
            BitmapFusionExecutionItem(
                id: "canonical-active",
                status: "active",
                region: "north",
                priority: 10
            )
        )
        try await context.save()

        let response = try await context.query(
            SelectQuery(projection: [.wildcard()],
            source: .table(
                    TableRef(BitmapFusionExecutionItem.persistableType)
                ),
            accessPath: .index(
                    IndexScanSource(
                        indexName: "bitmap_fusion_status",
                        indexType: .bitmap,
                        parameters: [
                            BitmapReadParameter.fieldName: .string("status"),
                            BitmapReadParameter.operation: .string(
                                BitmapReadParameter.equalsOperation
                            ),
                            BitmapReadParameter.values: .array([
                                .string("active")
                            ])
                        ]
                    )
                ))
        )
        let row = try #require(response.rows.first)
        #expect(response.rows.count == 1)
        #expect(try row.primitiveFields(columns: response.columns)["id"] == .string("canonical-active"))
        #expect(try row.primitiveFields(columns: response.columns)["status"] == .string("active"))
    }

    @Test("Missing bitmap ID mappings fail as corruption")
    func missingIdentifierMappingFailsExplicitly() async throws {
        let container = try await makeContainer()
        defer { await container.shutdown() }
        let context = container.testBaseContext()
        try context.insert(
            BitmapFusionExecutionItem(
                id: "orphaned",
                status: "active",
                region: "north",
                priority: 1
            )
        )
        try await context.save()

        let activeBitmap = try await bitmapSnapshot(
            for: "active",
            context: context,
            container: container
        )
        #expect(activeBitmap.cardinality == 1)
        let identifier = try #require(activeBitmap.identifiers.first)
        try await container.withTestBaseTransaction { transaction in
            let readable = try #require(
                try await context.indexQueryContext.readableIndex(
                    named: "bitmap_fusion_status",
                    indexType: .bitmap,
                    for: BitmapFusionExecutionItem.self,
                    transaction: transaction
                )
            )
            try transaction.clear(
                key: readable.subspace.subspace("ids").pack(
                    Tuple(Int(identifier))
                )
            )
        }

        let active = try Bitmap(
            BitmapFusionExecutionItem.fields.status,
            equals: "active"
        )
        await #expect {
            _ = try await context.execute(
                FusionQuery<BitmapFusionExecutionItem> {
                    active
                    Rank(BitmapFusionExecutionItem.fields.priority)
                }
            )
        } throws: { error in
            error as? FusionExecutionError == .corruptedIndex(.bitmap)
        }
    }

    private func makeContainer() async throws -> DBContainer {
        let entity = try BitmapFusionExecutionItem.schemaEntity
        let provider = BitmapIndexMaintainerProvider()
        var entityRuntime = try EntityRuntimeDefinition(
            BitmapFusionExecutionItem.self
        )
        try BitmapReadExecutors.register(with: &entityRuntime)
        try entityRuntime.register(provider)
        return try await DBContainer.open(
            testing: try Schema(entities: [entity]),
            configuration: .testing(storageEngine: InMemoryEngine()),
            runtimeConfiguration: try DatabaseRuntimeConfiguration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "bitmap-fusion-tests",
                    revision: 1
                ),
                indexMaintainerProviderDescriptors: [
                    .init(describing: provider),
                ],
                fusionIndexReadExecutors: [
                    BitmapFusionIndexReadExecutor(),
                ],
                entityRuntimes: [entityRuntime.registration()]
            ),
            security: .testingDisabled
        )
    }

    private func bitmapSnapshot(
        for value: String,
        context: DatabaseContext,
        container: DBContainer
    ) async throws -> (cardinality: Int, identifiers: [UInt32]) {
        try await container.withTestBaseTransaction { transaction in
            let readable = try #require(
                try await context.indexQueryContext.readableIndex(
                    named: "bitmap_fusion_status",
                    indexType: .bitmap,
                    for: BitmapFusionExecutionItem.self,
                    transaction: transaction
                )
            )
            let bitmap = try await BitmapIndexReader(
                subspace: readable.subspace
            ).bitmap(
                for: [try FieldValue.string(value).toTupleElement()],
                transaction: transaction,
                workMeter: DatabaseWorkMeter(
                    budget: ExecutionBudget(),
                    monotonicClock: TestProcessMonotonicClock()
                )
            ).promoteToOutput()
            return (bitmap.cardinality, Array(bitmap))
        }
    }
}

extension BitmapFusionInputTests {
    @Test("Exact ordered pages preserve the global top rows beyond the first bitmap candidates")
    func globalOrder() async throws {
        let db = try await makeContainer()
        defer { await db.shutdown() }
        let context = db.testBaseContext()
        let query = context.fetch(BitmapFusionExecutionItem.self)
            .where(BitmapFusionExecutionItem.fields.status == "active")
            .orderBy(BitmapFusionExecutionItem.fields.priority, .descending)
        struct Summary: Sendable {
            let id: String
            let priority: Int64
        }
        let projected = query.select(Summary.init, BitmapFusionExecutionItem.fields.id,
            BitmapFusionExecutionItem.fields.priority)
        var previous = 0
        for count in [30, 300, 1200] {
            for i in previous..<count {
                try context.insert(BitmapFusionExecutionItem(id: "record-\(i)", status: "active",
                    region: i < 30 ? "north" : "south", priority: Int64(i)))
                if (i + 1).isMultiple(of: 100) { try await context.save() }
            }
            try await context.save()
            previous = count
            let full = try await query.page(size: 30)
            #expect(full.items.map(\.priority) == (count - 30..<count).reversed().map(Int64.init))
            #expect(full.totalCount == nil)
            let page = try await projected.page(size: 30, includeTotalCount: true)
            #expect(page.items.map(\.priority) == (count - 30..<count).reversed().map(Int64.init))
            #expect(page.totalCount == UInt64(count))
            let selection = try BitmapFusionExecutionItem.select(BitmapFusionExecutionItem.fields.priority)
                .where(BitmapFusionExecutionItem.fields.status == "active")
                .orderBy(BitmapFusionExecutionItem.fields.priority, .descending)
            let rows = try await context.query(selection).page(size: 30)
            #expect(rows.items.map(\.values) == page.items.map { [.primitive(.int64($0.priority))] })
            #expect((page.nextCursor == nil) == (count == 30))
            if let cursor = page.nextCursor {
                let second = try await projected.page(size: 30, after: cursor)
                #expect(second.items.map(\.priority) == (count - 60..<count - 30).reversed().map(Int64.init))
                #expect(second.totalCount == nil)
                await #expect(throws: QueryPageError.invalidCursor) {
                    try await query.page(size: 30, after: cursor)
                }
            }
        }
        await #expect(throws: QueryPageError.conflictingWindow) {
            try await query.limit(5).page(size: 30)
        }
        await #expect(throws: QueryPageError.invalidSize) { try await query.page(size: 0) }
    }
}

@Persistable
private struct ScheduledVisit {
    var id: String
    var occurrences: [ClosedRange<Int32>]
    var point: GeographicPoint?
}

extension BitmapFusionInputTests {
    @Test("Schedule gaps, tied distances and read version changes")
    func scheduleAndDistance() async throws {
        let entity = try ScheduledVisit.schemaEntity
        let runtime = try EntityRuntimeDefinition(ScheduledVisit.self)
        let db = try await DBContainer.open(
            testing: try Schema(entities: [entity]),
            configuration: .testing(storageEngine: InMemoryEngine()),
            runtimeConfiguration: try DatabaseRuntimeConfiguration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(identifier: "schedule-tests", revision: 1),
                entityRuntimes: [runtime.registration()]
            ),
            security: .testingDisabled
        )
        defer { await db.shutdown() }
        let context = db.testBaseContext()
        let center = try GeographicPoint(latitude: 0, longitude: 179.9)
        let across = try GeographicPoint(latitude: 0, longitude: -179.9)
        for i in 0..<33 {
            try context.insert(ScheduledVisit(id: "place-\(i)",
                occurrences: i < 30 ? [1...1, 10...10] : [4...6, 5...9],
                point: i < 30 ? center : (i == 32 ? nil : across)))
        }
        try await context.save()
        let distance = ScheduledVisit.fields.point.distance(to: center)
        let radius = try QueryDistance.kilometers(25)
        let active = ScheduledVisit.fields.occurrences.overlaps(5...5)
        let query = context.fetch(ScheduledVisit.self).where(active).where(distance <= radius).orderBy(distance)
        let executed = try await query.execute()
        #expect(Set(executed.map(\.id)) == ["place-30", "place-31"])
        let count = try await query.count()
        #expect(count == 2)
        let selected = try await query.select({ $0 }, ScheduledVisit.fields.id).limit(1).execute()
        #expect(selected == ["place-30"])
        let outside = Predicate<ScheduledVisit>.not(distance <= radius)
        let missing = try await context.fetch(ScheduledVisit.self).where(outside).page(size: 10)
        #expect(missing.items.map(\.id) == ["place-32"])
        let exclusion = try ScheduledVisit.select(ScheduledVisit.fields.id).where(outside)
        let excluded = try await context.query(exclusion).page(size: 10)
        #expect(excluded.items.isEmpty)
        let plain = try await context.fetch(ScheduledVisit.self).page(size: 30)
        let after = try #require(plain.nextCursor)
        let final = try await context.fetch(ScheduledVisit.self).page(size: 30, after: after)
        #expect(final.items.count == 3)
        #expect(Set((plain.items + final.items).map(\.id)).count == 33)
        let first = try await query.page(size: 1, includeTotalCount: true)
        #expect(first.items.map(\.id) == ["place-30"])
        #expect(first.totalCount == 2)
        let cursor = try #require(first.nextCursor)
        let next = try await query.page(size: 1, after: cursor)
        #expect(next.items.map(\.id) == ["place-31"])
        #expect(next.nextCursor == nil)
        let selection = try ScheduledVisit.select(ScheduledVisit.fields.id)
            .where(distance <= radius).where(active).orderBy(distance)
        let rows = try await context.query(selection).page(size: 30)
        #expect(rows.items.map(\.values) == [[.primitive(.string("place-30"))], [.primitive(.string("place-31"))]])
        try context.insert(ScheduledVisit(id: "new", occurrences: [5...5], point: center))
        try await context.save()
        await #expect(throws: QueryPageError.invalidCursor) {
            try await query.page(size: 1, after: cursor)
        }
    }
}
