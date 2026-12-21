#if SQLITE
import Database
import DatabaseEngine
import DatabaseKit
import DatabaseRuntime
import DatabaseTypes
import TestSupport
import Testing

@Persistable
private struct InventoryItem {
    #Directory<InventoryItem>("inventory")
    var id: String
    var title: String
    var available: Int32
    var enabled: Bool
}

@Persistable
private struct Warehouse {
    #Directory<Warehouse>("depots")
    var id: String
    var capacity: Int64
}

@Persistable
private struct TaggedStock {
    #Directory<TaggedStock>("tagged")
    var id: String
    var units: Int64
    var tags: [String]
}

@Suite(.timeLimit(.minutes(1)))
struct ScalarAuthorityTests {
    @Test func incompatibleStorageRequiresMigration() async throws {
        for initial in [false, true] {
            try await checkStorage(initial: initial)
        }
    }

    private func checkStorage(initial: Bool) async throws {
        let database = try SQLiteTestDatabase(prefix: "authority-switch")
        defer { database.remove() }
        let schema = try Schema(entities: [Warehouse.schemaEntity])
        func open(_ rows: Bool) async throws -> DBContainer {
            let model = try DatabaseFrameworkRuntime.entity(Warehouse.self)
            let runtime = try DatabaseFrameworkRuntime.configuration(
                executionIdentity: .init(identifier: "same", revision: 1),
                entityRuntimes: [rows ? try model.storingRows() : model.storingKeys()])
            return try await DBContainer.open(for: schema, configuration: .file(database.path),
                runtimeConfiguration: runtime, security: .testingDisabled)
        }
        let original = try await open(initial)
        try await original.testBaseContext().withTransaction { transaction in
            try await transaction.save(Warehouse(id: "kept", capacity: 42), precondition: .notExists)
        }
        await original.shutdown()
        do {
            let incompatible = try await open(!initial)
            await incompatible.shutdown()
            Issue.record("Reopened a different storage authority, initial rows: \(initial)")
        } catch DatabaseSchemaRestorationError.indexPhysicalFingerprintMismatch {}
        let restored = try await open(initial)
        defer { await restored.shutdown() }
        let saved = try await restored.testBaseContext().withTransaction(configuration: .readOnly) { tx in
            try await tx.fetch(Warehouse.self, identifiedBy: "kept", consistency: .snapshot)
        }
        #expect(saved?.capacity == 42)
        if !initial {
            let query = restored.testBaseContext().fetch(Warehouse.self)
                .where(Warehouse.fields.capacity == 42)
            do {
                _ = try await query.page(size: 1, includeTotalCount: true)
                Issue.record("A keyed authority admitted a full candidate scan")
            } catch QueryPageError.unsupportedSelection {}
            let all = restored.testBaseContext().fetch(Warehouse.self)
            await #expect(throws: QueryPageError.unsupportedSelection) { try await query.execute() }
            await #expect(throws: QueryPageError.unsupportedSelection) { try await query.limit(1).execute() }
            await #expect(throws: QueryPageError.unsupportedSelection) { try await query.count() }
            await #expect(throws: QueryPageError.unsupportedSelection) { try await all.count() }
            let prefix = try await all.limit(1).execute()
            #expect(prefix.map(\.id) == ["kept"])
        }
    }

    @Test func automaticKeyedQueriesShareOneSelection() async throws {
        let database = try SQLiteTestDatabase(prefix: "tagged")
        defer { database.remove() }
        let schema = try Schema(entities: [TaggedStock.schemaEntity])
        let runtime = try DatabaseFrameworkRuntime.configuration(
            executionIdentity: .init(identifier: "tagged", revision: 1),
            entityRuntimes: [DatabaseFrameworkRuntime.entity(TaggedStock.self)])
        let container = try await DBContainer.open(for: schema, configuration: .file(database.path),
            runtimeConfiguration: runtime, security: .testingDisabled)
        defer { await container.shutdown() }
        let context = container.testBaseContext()
        try await context.withTransaction { tx in
            for n in 0..<1000 {
                try await tx.save(TaggedStock(id: String(n), units: Int64(n), tags: ["late", "late"]),
                                  precondition: .notExists)
            }
        }
        let all = context.fetch(TaggedStock.self)
        // A Swift filter would return two rows. Unsupported SQL must fail before enumeration.
        let disjunction = all.where((TaggedStock.fields.units == 998) || (TaggedStock.fields.units == 999))
        await #expect(throws: QueryPageError.unsupportedSelection) { try await disjunction.execute() }
        await #expect(throws: QueryPageError.unsupportedSelection) { try await disjunction.count() }
        await #expect(throws: QueryPageError.unsupportedSelection) { try await disjunction.page(size: 1) }
        let selected = all.where(TaggedStock.fields.units >= 998).orderBy(TaggedStock.fields.units, .descending)
        let result = try await selected.execute()
        #expect(result.map(\.id) == ["999", "998"])
        #expect(result.first?.tags == ["late", "late"])
        struct Label: Sendable {
            let tags: [String]
            let id: String
        }
        let labels = selected.select(Label.init, TaggedStock.fields.tags, TaggedStock.fields.id)
        let batch = try await labels.limit(2).execute()
        #expect(batch.map(\.id) == ["999", "998"])
        #expect(batch.map(\.tags) == result.map(\.tags))
        let start = try await labels.page(size: 1)
        let position = try #require(start.nextCursor)
        let end = try await labels.page(size: 1, after: position)
        #expect(start.items.first?.id == "999")
        #expect(end.items.first?.id == "998")
        #expect(end.items.first?.tags == ["late", "late"])
        #expect(end.nextCursor == nil)
        #expect(try await selected.count() == 2)
        #expect(try await all.count() == 1000)
        let page = try await selected.page(size: 1, includeTotalCount: true)
        #expect(page.items.map(\.id) == ["999"])
        #expect(page.totalCount == 2)
        let continuationPosition = try #require(page.nextCursor)
        let next = try await selected.page(size: 1, after: continuationPosition)
        #expect(next.items.map(\.id) == ["998"])
        #expect(try await selected.offset(1).limit(1).execute().map(\.id) == ["998"])
        try context.delete(result[0])
        try await context.save()
        #expect(try await selected.count() == 1)
    }

    @Test func ordinarySQLPageIsBounded() async throws {
        let db = try SQLiteTestDatabase(prefix: "normal-page")
        defer { db.remove() }
        let schema = try Schema(entities:[InventoryItem.schemaEntity])
        let runtime = try DatabaseFrameworkRuntime.configuration(
            executionIdentity: .init(identifier:"stock",revision:1),
            entityRuntimes:[DatabaseFrameworkRuntime.entity(InventoryItem.self)])
        let container = try await DBContainer.open(for:schema, configuration:.file(db.path),
            runtimeConfiguration:runtime,security:.testingDisabled)
        defer { await container.shutdown() }
        let context = container.testBaseContext()
        try await context.withTransaction { tx in
            for n in 1000..<1500 {
                try await tx.save(InventoryItem(id:String(n),title:"Product",available:Int32(n/2),enabled:n>=1400),
                                  precondition:.notExists)
            }
        }
        let selection = try InventoryItem.select(#field(\InventoryItem.title))
            .where(#field(\InventoryItem.enabled) == true)
        do {
            _ = try await context.query(selection).page(size:2,includeTotalCount:true,budget:.init(maximumWorkUnits:1))
            Issue.record("Missing SQL work admission")
        } catch DatabaseWorkLimitError.maximumWorkUnits(let stage,_,_,_) {
            #expect(stage == .aggregateInput)
        }
        let request = context.fetch(InventoryItem.self).where(InventoryItem.fields.enabled == true)
            .orderBy(InventoryItem.fields.available,.descending)
        let first = try await request.page(size:3,includeTotalCount:true)
        #expect(first.totalCount == 100)
        #expect(first.items.map(\.id) == ["1498","1499","1496"])
        let continuationPosition = try #require(first.nextCursor)
        let next = try await request.page(size:3,after:continuationPosition)
        #expect(next.items.map(\.id) == ["1497","1494","1495"])
    }
    enum Stop: Error { case rollback }
    @Test func saveSearchRollbackAndReopen() async throws {
        let database = try SQLiteTestDatabase(prefix: "scalar-authority")
        defer { database.remove() }
        let schema = try Schema(entities: [InventoryItem.schemaEntity, Warehouse.schemaEntity])
        let runtime = try DatabaseFrameworkRuntime.configuration(
            executionIdentity: .init(identifier: "stock", revision: 1),
            entityRuntimes: [DatabaseFrameworkRuntime.entity(InventoryItem.self).storingRows(),
                             DatabaseFrameworkRuntime.entity(Warehouse.self).storingRows()])
        let container = try await DBContainer.open(for: schema, configuration: .file(database.path),
            runtimeConfiguration: runtime, security: .testingDisabled)
        let context = container.testBaseContext()
        let selection = try InventoryItem.select(#field(\InventoryItem.title))
            .where(#field(\InventoryItem.available) > Int32(2) && #field(\InventoryItem.enabled) == true)
        try await context.withTransaction { transaction in
            try await transaction.save(Warehouse(id: "3", capacity: 88), precondition: .notExists)
            for n in 1...7 {
                let item = InventoryItem(id: String(n), title: "Title \(n)", available: Int32(n), enabled: n != 5)
                try await transaction.save(item, precondition: .notExists)
            }
            let page = try await context.query(selection).page(size: 2, includeTotalCount: true)
            #expect(page.totalCount == 4)
            #expect(page.items.map(\.values) == [[.primitive(.string("Title 3"))],[.primitive(.string("Title 4"))]])
        }
        do {
            try await context.withTransaction { transaction in
                let change = InventoryItem(id: "3", title: "replaced", available: 0, enabled: false)
                try await transaction.save(change, precondition: .exists)
                let page = try await context.query(selection).page(size: 2, includeTotalCount: true)
                #expect(page.totalCount == 3)
                throw Stop.rollback
            }
            Issue.record("Expected rollback")
        } catch Stop.rollback {}
        await container.shutdown()
        let reopened = try await DBContainer.open(for: schema, configuration: .file(database.path),
            runtimeConfiguration: runtime, security: .testingDisabled)

        let session = reopened.testBaseContext()
        let depots = try await session.fetch(Warehouse.self).limit(2).execute()
        #expect(depots.map(\.capacity) == [88])
        let count = try await session.fetch(InventoryItem.self).count()
        #expect(count == 7)
        let first = try await session.query(selection).page(size: 2, includeTotalCount: true)
        #expect(first.totalCount == 4)
        let cursor = try #require(first.nextCursor)
        let second = try await session.query(selection).page(size: 2, after: cursor)
        #expect(second.items.map(\.values) == [[.primitive(.string("Title 6"))],[.primitive(.string("Title 7"))]])
        #expect(second.nextCursor == nil)
        let saved = try await session.withTransaction(configuration: .readOnly) { tx in
            try await tx.fetch(InventoryItem.self, identifiedBy: "3", consistency: .snapshot)
        }
        #expect(saved?.title == "Title 3")
        try await session.withTransaction { tx in
            for n in 20...140 {
                let item = InventoryItem(id: "0" + String(n), title: "Hidden", available: 0, enabled: false)
                try await tx.save(item, precondition: .notExists)
            }
        }
        do {
            _ = try await session.query(selection).page(size: 1, after: cursor)
            Issue.record("A stale cursor was admitted")
        } catch QueryPageError.invalidCursor {}
        for total in [true, false] {
            do {
                _ = try await session.query(selection).page(size: 1, includeTotalCount: total,
                    budget: .init(maximumWorkUnits: 1))
                Issue.record("Expected input admission failure")
            } catch DatabaseWorkLimitError.maximumWorkUnits(let stage, _, _, _) {
                #expect(stage == (total ? .aggregateInput : .storageRow))
            }
            let recovered = try await session.query(selection).page(size: 1, includeTotalCount: true)
            #expect(recovered.totalCount == 4)
            #expect(recovered.items.map(\.values) == [[.primitive(.string("Title 3"))]])
        }
        await reopened.shutdown()
    }
}
#endif
