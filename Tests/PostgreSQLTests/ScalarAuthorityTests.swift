#if POSTGRESQL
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

@Suite(.timeLimit(.minutes(1)))
struct ScalarAuthorityTests {
    @Test func incompatibleStorageRequiresMigration() async throws {
        for initial in [false, true] {
            try await PostgreSQLScenarioCoordinator.shared.withIsolatedScenario {
                try await checkStorage(initial: initial)
            }
        }
    }

    private func checkStorage(initial: Bool) async throws {
        let schema = try Schema(entities: [Warehouse.schemaEntity])
        func open(_ rows: Bool) async throws -> DBContainer {
            let model = try DatabaseFrameworkRuntime.entity(Warehouse.self)
            return try await PostgreSQLScenarioCoordinator.shared.makeContainer(
                schema: schema, entityRuntimes: [rows ? try model.storingRows() : model.storingKeys()])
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
    }

    @Test func primaryKeyWindowsStayWithinInputBudget() async throws {
        try await PostgreSQLScenarioCoordinator.shared.withIsolatedScenario {
            let schema = try Schema(entities: [InventoryItem.schemaEntity])
            let db = try await PostgreSQLScenarioCoordinator.shared.makeContainer(
                schema: schema, entityRuntimes: [DatabaseFrameworkRuntime.entity(InventoryItem.self)])
            defer { await db.shutdown() }
            let context = db.testBaseContext()
            try await context.withTransaction { transaction in
                for n in 1000..<1200 {
                    let item = InventoryItem(id: String(n), title: "Title", available: Int32(n/2), enabled: true)
                    try await transaction.save(item, precondition: .notExists)
                }
            }
            let selection = try InventoryItem.select(#field(\InventoryItem.id))
            let query = context.query(selection)
            let first = try await query.page(size: 30, budget: .init(maximumWorkUnits: 100))
            let continuationPosition = try #require(first.nextCursor)
            let next = try await query.page(size: 30, after: continuationPosition,
                                            budget: .init(maximumWorkUnits: 100))
            #expect(first.items.count == 30)
            #expect(next.items.first?.values == [.primitive(.string("1030"))])
            let sorted = context.fetch(InventoryItem.self).orderBy(InventoryItem.fields.available, .descending)
            let sortedPage = try await sorted.page(size: 3, includeTotalCount: true)
            #expect(sortedPage.totalCount == 200)
            #expect(sortedPage.items.map(\.id) == ["1198","1199","1196"])
        }
    }

    enum Stop: Error { case rollback }
    @Test func saveSearchRollbackAndReopen() async throws {
        try await PostgreSQLScenarioCoordinator.shared.withIsolatedScenario {
            try await exerciseTransactions()
        }
    }

    private func exerciseTransactions() async throws {
        let schema = try Schema(entities: [InventoryItem.schemaEntity, Warehouse.schemaEntity])
        let registration = try DatabaseFrameworkRuntime.entity(InventoryItem.self).storingRows()
        let warehouse = try DatabaseFrameworkRuntime.entity(Warehouse.self).storingRows()
        let container = try await PostgreSQLScenarioCoordinator.shared.makeContainer(
            schema: schema, entityRuntimes: [registration, warehouse])
        let context = container.testBaseContext()
        let selection = try InventoryItem.select(#field(\InventoryItem.title))
            .where(#field(\InventoryItem.available) > Int32(2) && #field(\InventoryItem.enabled) == true)
        try await context.withTransaction { transaction in
            for n in 1...7 {
                let item = InventoryItem(id: String(n), title: "Title \(n)", available: Int32(n), enabled: n != 5)
                try await transaction.save(item, precondition: .notExists)
            }
            try await transaction.save(Warehouse(id: "3", capacity: 88), precondition: .notExists)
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
        let reopened = try await PostgreSQLScenarioCoordinator.shared.makeContainer(
            schema: schema, entityRuntimes: [registration, warehouse])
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
