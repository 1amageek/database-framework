#if SQLITE
import Foundation
import TestSupport
import Testing
import Database
import StorageKit
import TestHeartbeat
import DatabaseRuntime

@Persistable
private struct DatabaseFrameworkE2EAccount {
    #Directory<DatabaseFrameworkE2EAccount>("database-framework-e2e", "accounts")
    #Index(
        .ordered(
            name: "database_framework_e2e_account_email",
            keys: [.ascending(\DatabaseFrameworkE2EAccount.email)], unique: false))

    var id: String = UUID().uuidString
    var email: String = ""
    var age: Int64 = 0
}

@Persistable
private struct DatabaseFrameworkE2EOrder {
    #Directory<DatabaseFrameworkE2EOrder>(
        "database-framework-e2e",
        \DatabaseFrameworkE2EOrder.tenantID,
        "orders",
        layer: .partition
    )

    var id: String = UUID().uuidString
    var tenantID: String = ""
    var status: String = ""
    var total: Double = 0
}

@Persistable
private struct DatabaseFrameworkE2ETenantAccount {
    #Directory<DatabaseFrameworkE2ETenantAccount>(
        "database-framework-e2e",
        \DatabaseFrameworkE2ETenantAccount.tenantID,
        "tenant-accounts",
        layer: .partition
    )
    #Index(
        .ordered(
            name: "database_framework_e2e_tenant_account_email",
            keys: [.ascending(\DatabaseFrameworkE2ETenantAccount.email)], unique: false))

    var id: String = UUID().uuidString
    var tenantID: String = ""
    var email: String = ""
    var status: String = ""
}

@Persistable
private struct DatabaseFrameworkE2ELargeDocument {
    #Directory<DatabaseFrameworkE2ELargeDocument>("database-framework-e2e", "large-documents")
    #Index(
        .ordered(
            name: "database_framework_e2e_large_document_title",
            keys: [.ascending(\DatabaseFrameworkE2ELargeDocument.title)], unique: false))

    var id: String = UUID().uuidString
    var title: String = ""
    var body: String = ""
}

@Persistable
private struct DatabaseFrameworkE2ESecuredDocument: SecurityPolicy {
    #Directory<DatabaseFrameworkE2ESecuredDocument>("database-framework-e2e", "secured-documents")

    var id: String = UUID().uuidString
    var ownerID: String = ""
    var title: String = ""

    static func permitsRead(
        of resource: borrowing DatabaseFrameworkE2ESecuredDocument,
        in context: borrowing AuthorizationContext
    ) -> Bool {
        resource.ownerID == context.principal?.identifier
    }

    static func permitsQuery(
        _ query: borrowing SecurityQuery,
        in context: borrowing AuthorizationContext
    ) -> Bool {
        context.isAuthenticated
    }

    static func permitsCreate(
        _ newResource: borrowing DatabaseFrameworkE2ESecuredDocument,
        in context: borrowing AuthorizationContext
    ) -> Bool {
        newResource.ownerID == context.principal?.identifier
    }

    static func permitsUpdate(
        from resource: borrowing DatabaseFrameworkE2ESecuredDocument,
        to newResource: borrowing DatabaseFrameworkE2ESecuredDocument,
        in context: borrowing AuthorizationContext
    ) -> Bool {
        resource.ownerID == context.principal?.identifier
    }

    static func permitsDelete(
        _ resource: borrowing DatabaseFrameworkE2ESecuredDocument,
        in context: borrowing AuthorizationContext
    ) -> Bool {
        resource.ownerID == context.principal?.identifier
    }
}

@Persistable(type: "DatabaseFrameworkE2EMigratedAccount")
private struct DatabaseFrameworkE2EMigratedAccountV1 {
    #Directory<DatabaseFrameworkE2EMigratedAccountV1>("database-framework-e2e", "migrated-accounts")

    var id: String = UUID().uuidString
    var name: String
    var email: String
}

@Persistable(type: "DatabaseFrameworkE2EMigratedAccount")
private struct DatabaseFrameworkE2EMigratedAccountV2 {
    #Directory<DatabaseFrameworkE2EMigratedAccountV2>("database-framework-e2e", "migrated-accounts")
    #Index(
        .ordered(
            name: "database_framework_e2e_migrated_account_full_name",
            keys: [.ascending(\DatabaseFrameworkE2EMigratedAccountV2.fullName)], unique: false))

    var id: String = UUID().uuidString
    var fullName: String
    var email: String
    var age: Int64 = 0
}

private enum DatabaseFrameworkE2EMigrationSchemaV1: VersionedSchema {
    static let versionIdentifier = Schema.Version(1, 0, 0)
    static var entities: [Schema.Entity] {
        get throws(SchemaEntityError) {
            [try DatabaseFrameworkE2EMigratedAccountV1.schemaEntity]
        }
    }
}

private enum DatabaseFrameworkE2EMigrationSchemaV2: VersionedSchema {
    static let versionIdentifier = Schema.Version(2, 0, 0)
    static var entities: [Schema.Entity] {
        get throws(SchemaEntityError) {
            [try DatabaseFrameworkE2EMigratedAccountV2.schemaEntity]
        }
    }
}

private enum DatabaseFrameworkE2EMigrationPlan: SchemaMigrationPlan {
    static var schemas: [any VersionedSchema.Type] {
        [DatabaseFrameworkE2EMigrationSchemaV1.self, DatabaseFrameworkE2EMigrationSchemaV2.self,
        ]
    }

    static var stages: [MigrationStage] {
        [
            .custom(
                fromVersion: DatabaseFrameworkE2EMigrationSchemaV1.self,
                toVersion: DatabaseFrameworkE2EMigrationSchemaV2.self,
                willMigrate: migrateAccounts,
                didMigrate: nil
            )
        ]
    }

    static func migrateAccounts(context: MigrationContext) async throws {
        var migrated: [DatabaseFrameworkE2EMigratedAccountV2] = []

        for try await legacyAccount in context.enumerate(DatabaseFrameworkE2EMigratedAccountV1.self) {
            var account = DatabaseFrameworkE2EMigratedAccountV2(
                fullName: legacyAccount.name,
                email: legacyAccount.email
            )
            account.id = legacyAccount.id
            migrated.append(account)
        }

        guard !migrated.isEmpty else {
            return
        }

        try await context.batchUpdate(migrated, batchSize: 100)
    }
}

private enum DatabaseFrameworkE2ETransactionError: Error {
    case expectedRollback
}

private func databaseFrameworkE2ECountKeys(
    in subspace: Subspace,
    engine: any StorageEngine
) async throws -> Int {
    let range = subspace.range()
    return try await engine.withTransaction { transaction in
        var count = 0
        for _ in try await transaction.collectRange(
            from: .firstGreaterOrEqual(range.begin),
            to: .firstGreaterOrEqual(range.end),
            snapshot: true
        ) {
            count += 1
        }
        return count
    }
}

private func databaseFrameworkE2ELargeText(repetitions: Int = 8_000) -> String {
    (0..<repetitions)
        .map { "segment-\($0)-\(UUID().uuidString)" }
        .joined(separator: "|")
}

@Suite("DatabaseFramework E2E Tests", .serialized, .heartbeat)
struct DatabaseFrameworkE2ETests {
    private func order(id: String, tenantID: String, status: String, total: Double) -> DatabaseFrameworkE2EOrder {
        var order = DatabaseFrameworkE2EOrder(tenantID: tenantID, status: status, total: total)
        order.id = id
        return order
    }

    @Test("file-backed SQLite container persists indexed entities across container reopen")
    func fileBackedSQLiteContainerPersistsIndexedEntitiesAcrossContainerReopen() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))

        let writer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await writer.shutdown() }
        let writeContext = writer.testBaseContext()

        var alice = DatabaseFrameworkE2EAccount(email: "alice@example.com", age: 31)
        alice.id = "database-framework-e2e-alice"
        try writeContext.insert(alice)

        var bob = DatabaseFrameworkE2EAccount(email: "bob@example.com", age: 17)
        bob.id = "database-framework-e2e-bob"
        try writeContext.insert(bob)

        try await writeContext.save()

        let reader = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await reader.shutdown() }
        let readContext = reader.testBaseContext()
        let adults = try await readContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.age >= 18)
            .orderBy(DatabaseFrameworkE2EAccount.fields.email)
            .execute()

        #expect(adults.map { $0.id } == ["database-framework-e2e-alice"])
        #expect(adults.first?.email == "alice@example.com")

        try readContext.delete(alice)
        try await readContext.save()

        let verifier = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await verifier.shutdown() }
        let remaining = try await verifier.testBaseContext()
            .fetch(DatabaseFrameworkE2EAccount.self)
            .orderBy(DatabaseFrameworkE2EAccount.fields.email)
            .execute()

        #expect(remaining.map { $0.id } == ["database-framework-e2e-bob"])
    }

    @Test("SQLite scalar index removes old entries when indexed field is replaced")
    func sqliteScalarIndexRemovesOldEntriesWhenIndexedFieldIsReplaced() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-index-update-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }
        let context = container.testBaseContext()

        var original = DatabaseFrameworkE2EAccount(email: "old@example.com", age: 31)
        original.id = "database-framework-indexed-account"
        try context.insert(original)
        try await context.save()

        let beforeReplace = try await context.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "old@example.com")
            .execute()
        #expect(beforeReplace.map { $0.id } == ["database-framework-indexed-account"])

        var updated = original
        updated.email = "new@example.com"
        updated.age = 32
        try context.update(updated)
        try await context.save()

        let oldEmailResults = try await context.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "old@example.com")
            .execute()
        let newEmailResults = try await context.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "new@example.com")
            .execute()

        #expect(oldEmailResults.isEmpty)
        #expect(newEmailResults.map { $0.id } == ["database-framework-indexed-account"])
        #expect(newEmailResults.first?.age == 32)

        try context.delete(updated)
        try await context.save()

        let afterDelete = try await context.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "new@example.com")
            .execute()
        #expect(afterDelete.isEmpty)
    }

    @Test("SQLite stale update keeps scalar index consistent with stored row")
    func sqliteStaleUpdateKeepsScalarIndexConsistentWithStoredRow() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-stale-replace-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }

        var original = DatabaseFrameworkE2EAccount(email: "stale-original@example.com", age: 31)
        original.id = "database-framework-stale-account"
        let seedContext = container.testBaseContext()
        try seedContext.insert(original)
        try await seedContext.save()

        let firstContext = container.testBaseContext()
        var firstUpdate = original
        firstUpdate.email = "stale-first@example.com"
        firstUpdate.age = 32
        try firstContext.update(firstUpdate)
        try await firstContext.save()

        let secondContext = container.testBaseContext()
        var secondUpdate = original
        secondUpdate.email = "stale-second@example.com"
        secondUpdate.age = 33
        try secondContext.update(secondUpdate)
        try await secondContext.save()

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let verificationContext = verificationContainer.testBaseContext()

        let stored = try await verificationContext.model(
            for: original.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let originalEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "stale-original@example.com")
            .execute()
        let firstEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "stale-first@example.com")
            .execute()
        let secondEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "stale-second@example.com")
            .execute()

        #expect(stored?.email == "stale-second@example.com")
        #expect(stored?.age == 33)
        #expect(originalEmailHits.isEmpty)
        #expect(firstEmailHits.isEmpty)
        #expect(secondEmailHits.map { $0.id } == [original.id])
    }

    @Test("SQLite stale delete clears the current scalar index entry")
    func sqliteStaleDeleteClearsCurrentScalarIndexEntry() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-stale-delete-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }

        var original = DatabaseFrameworkE2EAccount(email: "delete-original@example.com", age: 31)
        original.id = "database-framework-stale-delete-account"
        let seedContext = container.testBaseContext()
        try seedContext.insert(original)
        try await seedContext.save()

        var updated = original
        updated.email = "delete-current@example.com"
        updated.age = 32
        let updateContext = container.testBaseContext()
        try updateContext.update(updated)
        try await updateContext.save()

        let deleteContext = container.testBaseContext()
        try deleteContext.delete(original, precondition: .exists)
        try await deleteContext.save()

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let verificationContext = verificationContainer.testBaseContext()

        let stored = try await verificationContext.model(
            for: original.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let originalEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "delete-original@example.com")
            .execute()
        let currentEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "delete-current@example.com")
            .execute()

        #expect(stored == nil)
        #expect(originalEmailHits.isEmpty)
        #expect(currentEmailHits.isEmpty)
    }

    @Test("SQLite default stale delete clears the current scalar index entry")
    func sqliteDefaultStaleDeleteClearsCurrentScalarIndexEntry() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-default-stale-delete-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }

        var original = DatabaseFrameworkE2EAccount(email: "default-delete-original@example.com", age: 31)
        original.id = "database-framework-default-stale-delete-account"
        let seedContext = container.testBaseContext()
        try seedContext.insert(original)
        try await seedContext.save()

        var updated = original
        updated.email = "default-delete-current@example.com"
        updated.age = 32
        let updateContext = container.testBaseContext()
        try updateContext.update(updated)
        try await updateContext.save()

        let deleteContext = container.testBaseContext()
        try deleteContext.delete(original)
        try await deleteContext.save()

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let verificationContext = verificationContainer.testBaseContext()

        let stored = try await verificationContext.model(
            for: original.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let originalEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "default-delete-original@example.com")
            .execute()
        let currentEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "default-delete-current@example.com")
            .execute()

        #expect(stored == nil)
        #expect(originalEmailHits.isEmpty)
        #expect(currentEmailHits.isEmpty)
    }

    @Test("SQLite stale delete evaluates security against the stored row")
    func sqliteStaleDeleteEvaluatesSecurityAgainstStoredRow() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-secure-stale-delete-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2ESecuredDocument.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2ESecuredDocument.self)],
                authorizationPolicies: [
                    AuthorizationPolicyHandler(DatabaseFrameworkE2ESecuredDocument.self)
                ]
            ),
            security: .enabled()
        )
        defer { await container.shutdown() }
        #if MultiBase
        try await container.grantTestBaseAccess(
            to: .principal("alice"),
            access: [.read, .write]
        )
        #endif

        var original = DatabaseFrameworkE2ESecuredDocument(ownerID: "alice", title: "Original")
        original.id = "database-framework-secure-stale-delete-document"
        let aliceAuthorization = AuthorizationContext.authenticated(
            Principal(identifier: "alice")
        )
        let createContext = container.testBaseContext(
            authorization: aliceAuthorization
        )
        try createContext.insert(original)
        try await createContext.save()

        struct Headline: Sendable {
            let title: String
            let id: String
        }
        let fields = DatabaseFrameworkE2ESecuredDocument.fields
        let headlines = createContext.fetch(DatabaseFrameworkE2ESecuredDocument.self)
            .select(Headline.init, fields.title, fields.id)
        let visible = try await headlines.limit(1).execute()
        #expect(visible.map(\.title) == ["Original"])

        var transferred = original
        transferred.ownerID = "bob"
        transferred.title = "Transferred"
        let updateContext = container.testBaseContext(
            authorization: aliceAuthorization
        )
        try updateContext.update(transferred)
        try await updateContext.save()

        await #expect(throws: SecurityError.self) {
            try await headlines.limit(1).execute()
        }
        do {
            let deleteContext = container.testBaseContext(
                authorization: aliceAuthorization
            )
            try deleteContext.delete(original)
            try await deleteContext.save()
            Issue.record("Expected stale delete to be denied by current stored owner")
        } catch let error as SecurityError {
            #expect(error.operation == .delete)
            #expect(error.resource?.id == .string(original.id))
            #expect(error.userID == "alice")
        }

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2ESecuredDocument.self)]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let stored = try await verificationContainer.testBaseContext().model(
            for: original.id,
            as: DatabaseFrameworkE2ESecuredDocument.self
        )

        #expect(stored?.ownerID == "bob")
        #expect(stored?.title == "Transferred")
    }

    @Test("SQLite duplicate insert preserves stored row and scalar index")
    func sqliteDuplicateInsertPreservesStoredRowAndScalarIndex() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-duplicate-create-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }

        var original = DatabaseFrameworkE2EAccount(email: "create-original@example.com", age: 31)
        original.id = "database-framework-duplicate-create-account"
        let seedContext = container.testBaseContext()
        try seedContext.insert(original)
        try await seedContext.save()

        var duplicate = original
        duplicate.email = "create-duplicate@example.com"
        duplicate.age = 32
        let duplicateContext = container.testBaseContext()
        try duplicateContext.insert(duplicate)

        do {
            try await duplicateContext.save()
            Issue.record("Expected duplicate create to fail")
        } catch let error as DatabaseContextError {
            if case .preconditionFailed(let identity, let precondition, _) = error {
                #expect(identity.entity == DatabaseFrameworkE2EAccount.persistableType)
                #expect(identity.id == .string(original.id))
                #expect(precondition == .notExists)
            } else {
                Issue.record("Unexpected context error: \(error)")
            }
        }

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let verificationContext = verificationContainer.testBaseContext()

        let stored = try await verificationContext.model(
            for: original.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let originalEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "create-original@example.com")
            .execute()
        let duplicateEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "create-duplicate@example.com")
            .execute()

        #expect(stored?.email == "create-original@example.com")
        #expect(stored?.age == 31)
        #expect(originalEmailHits.map { $0.id } == [original.id])
        #expect(duplicateEmailHits.isEmpty)
    }

    @Test("SQLite blind upsert clears the current scalar index entry")
    func sqliteBlindUpsertClearsCurrentScalarIndexEntry() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-upsert-index-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }

        var original = DatabaseFrameworkE2EAccount(email: "upsert-original@example.com", age: 31)
        original.id = "database-framework-upsert-account"
        let seedContext = container.testBaseContext()
        try seedContext.insert(original)
        try await seedContext.save()

        var current = original
        current.email = "upsert-current@example.com"
        current.age = 32
        let updateContext = container.testBaseContext()
        try updateContext.update(current)
        try await updateContext.save()

        var upserted = original
        upserted.email = "upsert-final@example.com"
        upserted.age = 33
        let upsertContext = container.testBaseContext()
        try upsertContext.upsert(upserted)
        try await upsertContext.save()

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let verificationContext = verificationContainer.testBaseContext()

        let stored = try await verificationContext.model(
            for: original.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let originalEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "upsert-original@example.com")
            .execute()
        let currentEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "upsert-current@example.com")
            .execute()
        let finalEmailHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "upsert-final@example.com")
            .execute()

        #expect(stored?.email == "upsert-final@example.com")
        #expect(stored?.age == 33)
        #expect(originalEmailHits.isEmpty)
        #expect(currentEmailHits.isEmpty)
        #expect(finalEmailHits.map { $0.id } == [original.id])
    }

    @Test("SQLite dynamic directory keeps tenant indexes isolated across update and delete")
    func sqliteDynamicDirectoryKeepsTenantIndexesIsolatedAcrossUpdateAndDelete() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-dynamic-index-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2ETenantAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2ETenantAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }
        let context = container.testBaseContext()

        var tenantA = DatabaseFrameworkE2ETenantAccount(
            tenantID: "tenant-a",
            email: "shared@example.com",
            status: "active"
        )
        tenantA.id = "database-framework-tenant-a-account"
        var tenantB = DatabaseFrameworkE2ETenantAccount(
            tenantID: "tenant-b",
            email: "shared@example.com",
            status: "active"
        )
        tenantB.id = "database-framework-tenant-b-account"

        try context.insert(tenantA)
        try context.insert(tenantB)
        try await context.save()

        var updatedTenantA = tenantA
        updatedTenantA.email = "tenant-a-updated@example.com"
        let updateContext = container.testBaseContext()
        try updateContext.update(updatedTenantA)
        try await updateContext.save()

        let tenantAAfterUpdate = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-a")
            .where(DatabaseFrameworkE2ETenantAccount.fields.email == "tenant-a-updated@example.com")
            .execute()
        let tenantAOldEmail = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-a")
            .where(DatabaseFrameworkE2ETenantAccount.fields.email == "shared@example.com")
            .execute()
        let tenantBSharedEmail = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-b")
            .where(DatabaseFrameworkE2ETenantAccount.fields.email == "shared@example.com")
            .execute()

        #expect(tenantAAfterUpdate.map { $0.id } == ["database-framework-tenant-a-account"])
        #expect(tenantAOldEmail.isEmpty)
        #expect(tenantBSharedEmail.map { $0.id } == ["database-framework-tenant-b-account"])

        let deleteContext = container.testBaseContext()
        try deleteContext.delete(updatedTenantA)
        try await deleteContext.save()

        let tenantAAfterDelete = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-a")
            .where(DatabaseFrameworkE2ETenantAccount.fields.email == "tenant-a-updated@example.com")
            .execute()
        let tenantBAfterDelete = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-b")
            .where(DatabaseFrameworkE2ETenantAccount.fields.email == "shared@example.com")
            .execute()

        #expect(tenantAAfterDelete.isEmpty)
        #expect(tenantBAfterDelete.map { $0.id } == ["database-framework-tenant-b-account"])
    }

    @Test("SQLite partition move transfers rows and indexes atomically")
    func sqlitePartitionMoveTransfersRowsAndIndexesAtomically() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-dynamic-move-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2ETenantAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2ETenantAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }

        var original = DatabaseFrameworkE2ETenantAccount(
            tenantID: "tenant-move-a",
            email: "move-original@example.com",
            status: "active"
        )
        original.id = "database-framework-tenant-move-account"
        let seedContext = container.testBaseContext()
        try seedContext.insert(original)
        try await seedContext.save()

        var moved = original
        moved.tenantID = "tenant-move-b"
        moved.email = "move-current@example.com"
        moved.status = "moved"
        let moveContext = container.testBaseContext()
        try moveContext.delete(original, precondition: .exists)
        try moveContext.insert(moved, precondition: .notExists)
        try await moveContext.save()

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2ETenantAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let oldPartitionAll = try await verificationContainer.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-move-a")
            .execute()
        let oldPartitionOldEmail = try await verificationContainer.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-move-a")
            .where(DatabaseFrameworkE2ETenantAccount.fields.email == "move-original@example.com")
            .execute()
        let oldPartitionNewEmail = try await verificationContainer.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-move-a")
            .where(DatabaseFrameworkE2ETenantAccount.fields.email == "move-current@example.com")
            .execute()
        let newPartitionNewEmail = try await verificationContainer.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-move-b")
            .where(DatabaseFrameworkE2ETenantAccount.fields.email == "move-current@example.com")
            .execute()

        #expect(oldPartitionAll.isEmpty)
        #expect(oldPartitionOldEmail.isEmpty)
        #expect(oldPartitionNewEmail.isEmpty)
        #expect(newPartitionNewEmail.map { $0.id } == [original.id])
        #expect(newPartitionNewEmail.first?.tenantID == "tenant-move-b")
        #expect(newPartitionNewEmail.first?.status == "moved")
    }

    @Test("SQLite large blob indexed update delete and rollback keep blobs and indexes consistent")
    func sqliteLargeBlobIndexedUpdateDeleteAndRollbackKeepBlobsAndIndexesConsistent() async throws {
        let schema = try Schema(entities: [try DatabaseFrameworkE2ELargeDocument.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.inMemory(
            for: schema,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2ELargeDocument.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }
        let subspace = try await container.testBaseDirectory(
            for: DatabaseFrameworkE2ELargeDocument.self
        )
        let blobsSubspace = subspace.subspace(SubspaceKey.blobs)

        var original = DatabaseFrameworkE2ELargeDocument(
            title: "large-original",
            body: databaseFrameworkE2ELargeText()
        )
        original.id = "database-framework-large-document"
        let seedContext = container.testBaseContext()
        try seedContext.insert(original)
        try await seedContext.save()

        let blobCountAfterInsert = try await databaseFrameworkE2ECountKeys(
            in: blobsSubspace,
            engine: container.engine
        )
        let originalTitleHits = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ELargeDocument.self)
            .where(DatabaseFrameworkE2ELargeDocument.fields.title == "large-original")
            .execute()

        #expect(blobCountAfterInsert > 0)
        #expect(originalTitleHits.map { $0.id } == [original.id])

        var compact = original
        compact.title = "large-compact"
        compact.body = "small body"
        let updateContext = container.testBaseContext()
        try updateContext.update(compact)
        try await updateContext.save()

        let blobCountAfterCompact = try await databaseFrameworkE2ECountKeys(
            in: blobsSubspace,
            engine: container.engine
        )
        let oldTitleHits = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ELargeDocument.self)
            .where(DatabaseFrameworkE2ELargeDocument.fields.title == "large-original")
            .execute()
        let compactTitleHits = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ELargeDocument.self)
            .where(DatabaseFrameworkE2ELargeDocument.fields.title == "large-compact")
            .execute()

        #expect(blobCountAfterCompact == 0)
        #expect(oldTitleHits.isEmpty)
        #expect(compactTitleHits.map { $0.id } == [original.id])

        let compactForRollback = compact
        do {
            try await container.testBaseContext().withTransaction { transaction in
                var rolledBack = compactForRollback
                rolledBack.title = "large-rolled-back"
                rolledBack.body = databaseFrameworkE2ELargeText()
                try await transaction.save(
                    rolledBack,
                    precondition: .exists
                )
                throw DatabaseFrameworkE2ETransactionError.expectedRollback
            }
            Issue.record("Expected transaction rollback")
        } catch let error as DatabaseFrameworkE2ETransactionError {
            #expect(error == .expectedRollback)
        }

        let blobCountAfterRollback = try await databaseFrameworkE2ECountKeys(
            in: blobsSubspace,
            engine: container.engine
        )
        let rolledBackTitleHits = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ELargeDocument.self)
            .where(DatabaseFrameworkE2ELargeDocument.fields.title == "large-rolled-back")
            .execute()
        let compactAfterRollbackHits = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ELargeDocument.self)
            .where(DatabaseFrameworkE2ELargeDocument.fields.title == "large-compact")
            .execute()

        #expect(blobCountAfterRollback == 0)
        #expect(rolledBackTitleHits.isEmpty)
        #expect(compactAfterRollbackHits.map { $0.id } == [original.id])

        let deleteContext = container.testBaseContext()
        try deleteContext.delete(compact)
        try await deleteContext.save()

        let blobCountAfterDelete = try await databaseFrameworkE2ECountKeys(
            in: blobsSubspace,
            engine: container.engine
        )
        let compactAfterDeleteHits = try await container.testBaseContext()
            .fetch(DatabaseFrameworkE2ELargeDocument.self)
            .where(DatabaseFrameworkE2ELargeDocument.fields.title == "large-compact")
            .execute()

        #expect(blobCountAfterDelete == 0)
        #expect(compactAfterDeleteHits.isEmpty)
    }

    @Test("SQLite transaction stale delete clears the current scalar index entry")
    func sqliteTransactionStaleDeleteClearsCurrentScalarIndexEntry() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-transaction-stale-delete-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }

        var original = DatabaseFrameworkE2EAccount(
            email: "transaction-delete-original@example.com",
            age: 31
        )
        original.id = "database-framework-transaction-stale-delete-account"
        let seedContext = container.testBaseContext()
        try seedContext.insert(original)
        try await seedContext.save()

        var current = original
        current.email = "transaction-delete-current@example.com"
        current.age = 32
        let updateContext = container.testBaseContext()
        try updateContext.update(current)
        try await updateContext.save()

        let originalForTransactionDelete = original
        try await container.testBaseContext().withTransaction { transaction in
            try await transaction.delete(originalForTransactionDelete)
        }

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let stored = try await verificationContainer.testBaseContext().model(
            for: original.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let originalEmailHits = try await verificationContainer.testBaseContext()
            .fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "transaction-delete-original@example.com")
            .execute()
        let currentEmailHits = try await verificationContainer.testBaseContext()
            .fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "transaction-delete-current@example.com")
            .execute()

        #expect(stored == nil)
        #expect(originalEmailHits.isEmpty)
        #expect(currentEmailHits.isEmpty)
    }

    @Test("SQLite failed update leaves no partial writes and same-context retry succeeds")
    func sqliteFailedUpdateLeavesNoPartialWritesAndSameContextRetrySucceeds() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-replace-retry-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }
        let retryingContext = container.testBaseContext()

        var original = DatabaseFrameworkE2EAccount(email: "before@example.com", age: 29)
        original.id = "database-framework-retry-account"
        var updated = original
        updated.email = "after@example.com"
        updated.age = 30

        try retryingContext.update(updated)

        do {
            try await retryingContext.save()
            Issue.record("Expected update on missing row to fail")
        } catch let error as DatabaseContextError {
            if case .preconditionFailed(let identity, let precondition, _) = error {
                #expect(identity.entity == DatabaseFrameworkE2EAccount.persistableType)
                #expect(identity.id == .string("database-framework-retry-account"))
                #expect(precondition == .exists)
            } else {
                Issue.record("Unexpected context error: \(error)")
            }
        }

        let afterFailureContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await afterFailureContainer.shutdown() }
        let afterFailureContext = afterFailureContainer.testBaseContext()

        let pendingView = try await retryingContext.model(
            for: "database-framework-retry-account",
            as: DatabaseFrameworkE2EAccount.self
        )
        let persistedBeforeSeed = try await afterFailureContext.model(
            for: "database-framework-retry-account",
            as: DatabaseFrameworkE2EAccount.self
        )
        let leakedNewEmail = try await afterFailureContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "after@example.com")
            .execute()

        #expect(pendingView?.email == "after@example.com")
        #expect(persistedBeforeSeed == nil)
        #expect(leakedNewEmail.isEmpty)

        let seedingContext = container.testBaseContext()
        try seedingContext.insert(original)
        try await seedingContext.save()

        try await retryingContext.save()

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let verificationContext = verificationContainer.testBaseContext()
        let stored = try await verificationContext.model(
            for: "database-framework-retry-account",
            as: DatabaseFrameworkE2EAccount.self
        )
        let oldEmailResults = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "before@example.com")
            .execute()
        let newEmailResults = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "after@example.com")
            .execute()

        #expect(stored?.email == "after@example.com")
        #expect(stored?.age == 30)
        #expect(oldEmailResults.isEmpty)
        #expect(newEmailResults.map { $0.id } == ["database-framework-retry-account"])
    }

    @Test("SQLite failed multi-change save restores all pending mutations for retry")
    func sqliteFailedMultiChangeSaveRestoresAllPendingMutationsForRetry() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-multi-retry-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }
        let retryingContext = container.testBaseContext()

        var created = DatabaseFrameworkE2EAccount(email: "created@example.com", age: 21)
        created.id = "database-framework-created-account"
        var missingOriginal = DatabaseFrameworkE2EAccount(email: "legacy-before@example.com", age: 44)
        missingOriginal.id = "database-framework-missing-account"
        var missingUpdated = missingOriginal
        missingUpdated.email = "legacy-after@example.com"
        missingUpdated.age = 45

        try retryingContext.insert(created)
        try retryingContext.update(missingUpdated)

        do {
            try await retryingContext.save()
            Issue.record("Expected multi-change save to fail")
        } catch let error as DatabaseContextError {
            if case .preconditionFailed(let identity, let precondition, _) = error {
                #expect(identity.entity == DatabaseFrameworkE2EAccount.persistableType)
                #expect(identity.id == .string("database-framework-missing-account"))
                #expect(precondition == .exists)
            } else {
                Issue.record("Unexpected context error: \(error)")
            }
        }

        let afterFailureContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await afterFailureContainer.shutdown() }
        let afterFailureContext = afterFailureContainer.testBaseContext()

        let pendingCreated = try await retryingContext.model(
            for: created.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let pendingUpdated = try await retryingContext.model(
            for: missingUpdated.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let persistedCreated = try await afterFailureContext.model(
            for: created.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let persistedUpdated = try await afterFailureContext.model(
            for: missingUpdated.id,
            as: DatabaseFrameworkE2EAccount.self
        )

        #expect(pendingCreated?.email == "created@example.com")
        #expect(pendingUpdated?.email == "legacy-after@example.com")
        #expect(persistedCreated == nil)
        #expect(persistedUpdated == nil)

        let seedingContext = container.testBaseContext()
        try seedingContext.insert(missingOriginal)
        try await seedingContext.save()

        try await retryingContext.save()

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let verificationContext = verificationContainer.testBaseContext()
        let storedCreated = try await verificationContext.model(
            for: created.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let storedUpdated = try await verificationContext.model(
            for: missingUpdated.id,
            as: DatabaseFrameworkE2EAccount.self
        )
        let oldUpdatedEmailResults = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "legacy-before@example.com")
            .execute()
        let newUpdatedEmailResults = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "legacy-after@example.com")
            .execute()

        #expect(storedCreated?.email == "created@example.com")
        #expect(storedUpdated?.email == "legacy-after@example.com")
        #expect(storedUpdated?.age == 45)
        #expect(oldUpdatedEmailResults.isEmpty)
        #expect(newUpdatedEmailResults.map { $0.id } == ["database-framework-missing-account"])
    }

    @Test("SQLite failed cross-store save rolls back static and dynamic directory writes")
    func sqliteFailedCrossStoreSaveRollsBackStaticAndDynamicDirectoryWrites() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-cross-store-retry-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(
            entities: [
                try DatabaseFrameworkE2EAccount.schemaEntity,
                try DatabaseFrameworkE2ETenantAccount.schemaEntity,
            ],
            version: .init(1, 0, 0)
        )
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self), try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2ETenantAccount.self),
                ]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }
        let retryingContext = container.testBaseContext()

        var staticCreated = DatabaseFrameworkE2EAccount(email: "cross-store-created@example.com", age: 20)
        staticCreated.id = "database-framework-cross-store-created"
        var tenantCreated = DatabaseFrameworkE2ETenantAccount(
            tenantID: "tenant-cross",
            email: "cross-store-tenant-created@example.com",
            status: "new"
        )
        tenantCreated.id = "database-framework-cross-store-tenant-created"
        var missingOriginal = DatabaseFrameworkE2EAccount(email: "cross-store-missing-before@example.com", age: 40)
        missingOriginal.id = "database-framework-cross-store-missing"
        var missingUpdated = missingOriginal
        missingUpdated.email = "cross-store-missing-after@example.com"
        missingUpdated.age = 41

        try retryingContext.insert(staticCreated)
        try retryingContext.insert(tenantCreated)
        try retryingContext.update(missingUpdated)

        do {
            try await retryingContext.save()
            Issue.record("Expected cross-store save to fail")
        } catch let error as DatabaseContextError {
            if case .preconditionFailed(let identity, let precondition, _) = error {
                #expect(identity.entity == DatabaseFrameworkE2EAccount.persistableType)
                #expect(identity.id == .string(missingOriginal.id))
                #expect(precondition == .exists)
            } else {
                Issue.record("Unexpected context error: \(error)")
            }
        }

        let afterFailureContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self), try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2ETenantAccount.self),
                ]
            ),
            security: .testingDisabled
        )
        defer { await afterFailureContainer.shutdown() }
        let afterFailureContext = afterFailureContainer.testBaseContext()
        let leakedStatic = try await afterFailureContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "cross-store-created@example.com")
            .execute()
        let leakedTenant = try await afterFailureContainer.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-cross")
            .where(DatabaseFrameworkE2ETenantAccount.fields.email == "cross-store-tenant-created@example.com")
            .execute()
        let leakedReplacement = try await afterFailureContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "cross-store-missing-after@example.com")
            .execute()

        #expect(leakedStatic.isEmpty)
        #expect(leakedTenant.isEmpty)
        #expect(leakedReplacement.isEmpty)

        let seedContext = container.testBaseContext()
        try seedContext.insert(missingOriginal)
        try await seedContext.save()

        try await retryingContext.save()

        let verificationContainer = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self), try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2ETenantAccount.self),
                ]
            ),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let verificationContext = verificationContainer.testBaseContext()
        let storedStatic = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "cross-store-created@example.com")
            .execute()
        let storedTenant = try await verificationContainer.testBaseContext()
            .fetch(DatabaseFrameworkE2ETenantAccount.self)
            .partition(DatabaseFrameworkE2ETenantAccount.fields.tenantID, equals: "tenant-cross")
            .where(DatabaseFrameworkE2ETenantAccount.fields.email == "cross-store-tenant-created@example.com")
            .execute()
        let oldReplacementHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "cross-store-missing-before@example.com")
            .execute()
        let newReplacementHits = try await verificationContext.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "cross-store-missing-after@example.com")
            .execute()

        #expect(storedStatic.map { $0.id } == [staticCreated.id])
        #expect(storedTenant.map { $0.id } == [tenantCreated.id])
        #expect(oldReplacementHits.isEmpty)
        #expect(newReplacementHits.map { $0.id } == [missingUpdated.id])
    }

    @Test("SQLite transaction rollback discards staged writes and index entries")
    func sqliteTransactionRollbackDiscardsStagedWritesAndIndexEntries() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-transaction-rollback-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EAccount.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EAccount.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }
        let context = container.testBaseContext()

        do {
            try await context.withTransaction { tx in
                var alice = DatabaseFrameworkE2EAccount(email: "rollback-alice@example.com", age: 31)
                alice.id = "database-framework-rollback-alice"
                var bob = DatabaseFrameworkE2EAccount(email: "rollback-bob@example.com", age: 18)
                bob.id = "database-framework-rollback-bob"

                try await tx.save(alice)
                try await tx.save(bob)

                throw DatabaseFrameworkE2ETransactionError.expectedRollback
            }
            Issue.record("Expected transaction to throw")
        } catch let error as DatabaseFrameworkE2ETransactionError {
            #expect(error == .expectedRollback)
        }

        let storedAccounts = try await context.fetch(DatabaseFrameworkE2EAccount.self)
            .orderBy(DatabaseFrameworkE2EAccount.fields.email)
            .execute()
        let aliceIndexHits = try await context.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "rollback-alice@example.com")
            .execute()
        let bobIndexHits = try await context.fetch(DatabaseFrameworkE2EAccount.self)
            .where(DatabaseFrameworkE2EAccount.fields.email == "rollback-bob@example.com")
            .execute()

        #expect(storedAccounts.isEmpty)
        #expect(aliceIndexHits.isEmpty)
        #expect(bobIndexHits.isEmpty)
    }

    @Test("SQLite container filters, sorts, pages, updates, and deletes within tenant scoped queries")
    func sqliteContainerHandlesComplexTenantScopedWorkflow() async throws {
        let directory = FileManager.default.temporaryDirectory
            .appendingPathComponent("database-framework-partition-e2e-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer {
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                Issue.record("Failed to clean up temporary E2E directory: \(error)")
            }
        }

        let databasePath = directory.appendingPathComponent("database-framework.sqlite").path
        let schema = try Schema(entities: [try DatabaseFrameworkE2EOrder.schemaEntity], version: .init(1, 0, 0))
        let container = try await DBContainer.sqlite(
            for: schema,
            path: databasePath,
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EOrder.self)]
            ),
            security: .testingDisabled
        )
        defer { await container.shutdown() }
        let context = container.testBaseContext()

        let tenantA = "tenant-a"
        let tenantB = "tenant-b"
        let orders = [
            order(id: "order-a-1", tenantID: tenantA, status: "open", total: 40),
            order(id: "order-a-2", tenantID: tenantA, status: "open", total: 95),
            order(id: "order-a-3", tenantID: tenantA, status: "closed", total: 125),
            order(id: "order-a-4", tenantID: tenantA, status: "open", total: 70),
            order(id: "order-b-1", tenantID: tenantB, status: "open", total: 250),
        ]
        for order in orders {
            try context.insert(order)
        }
        try await context.save()

        for number in 1000..<2000 {
            try context.insert(order(id: "late-\(number)", tenantID: "tenant-c",
                                     status: number >= 1997 ? "open" : "closed", total: Double(number / 2) + 0.25))
        }
        try await context.save()
        let partition = context.fetch(DatabaseFrameworkE2EOrder.self)
            .partition(DatabaseFrameworkE2EOrder.fields.tenantID, equals: "tenant-c")
        let late = partition.where(DatabaseFrameworkE2EOrder.fields.status == "open")
            .orderBy(DatabaseFrameworkE2EOrder.fields.total, .descending)
        let page = try await late.page(size: 1, includeTotalCount: true)
        #expect(page.totalCount == 3)
        #expect(page.items.map(\.id) == ["late-1998"])
        let continuationPosition = try #require(page.nextCursor)
        let continued = try await late.page(size: 1, after: continuationPosition)
        let skipped = try await late.offset(1).limit(1).execute()
        #expect(skipped.map(\.id) == ["late-1999"])
        #expect(continued.items.map(\.id) == skipped.map(\.id))
        #expect(try await partition.count() == 1000)
        #expect(try await late.count() == 3)

        let topOpenOrders = try await context.fetch(DatabaseFrameworkE2EOrder.self)
            .partition(DatabaseFrameworkE2EOrder.fields.tenantID, equals: tenantA)
            .where(DatabaseFrameworkE2EOrder.fields.status == "open")
            .orderBy(DatabaseFrameworkE2EOrder.fields.total, .descending)
            .limit(2)
            .execute()

        #expect(topOpenOrders.map { $0.id } == ["order-a-2", "order-a-4"])
        #expect(topOpenOrders.allSatisfy { $0.tenantID == tenantA && $0.status == "open" })

        let skippedOrder = try await context.fetch(DatabaseFrameworkE2EOrder.self)
            .partition(DatabaseFrameworkE2EOrder.fields.tenantID, equals: tenantA)
            .where(DatabaseFrameworkE2EOrder.fields.status == "open")
            .orderBy(DatabaseFrameworkE2EOrder.fields.total, .descending)
            .offset(2)
            .limit(1)
            .execute()

        #expect(skippedOrder.map { $0.id } == ["order-a-1"])

        let updated = order(id: "order-a-1", tenantID: tenantA, status: "closed", total: 150)
        try context.update(updated)
        try await context.save()

        let openCountAfterUpdate = try await context.fetch(DatabaseFrameworkE2EOrder.self)
            .partition(DatabaseFrameworkE2EOrder.fields.tenantID, equals: tenantA)
            .where(DatabaseFrameworkE2EOrder.fields.status == "open")
            .count()
        #expect(openCountAfterUpdate == 2)

        let tenantBOpen = try await context.fetch(DatabaseFrameworkE2EOrder.self)
            .partition(DatabaseFrameworkE2EOrder.fields.tenantID, equals: tenantB)
            .where(DatabaseFrameworkE2EOrder.fields.status == "open")
            .execute()
        #expect(tenantBOpen.map { $0.id } == ["order-b-1"])

        try context.delete(updated)
        try await context.save()

        let tenantAAfterDelete = try await context.fetch(DatabaseFrameworkE2EOrder.self)
            .partition(DatabaseFrameworkE2EOrder.fields.tenantID, equals: tenantA)
            .orderBy(DatabaseFrameworkE2EOrder.fields.id)
            .execute()
        #expect(tenantAAfterDelete.map { $0.id } == ["order-a-2", "order-a-3", "order-a-4"])
    }

    @Test("SQLite migration rewrites legacy entities and serves them through the new indexed schema")
    func sqliteMigrationRewritesLegacyEntitiesAndServesNewIndexedSchema() async throws {
        let database = try SQLiteTestDatabase(prefix: "e2e-schema-migration")
        defer { database.remove() }

        let initialContainer = try await DBContainer.open(
            for: DatabaseFrameworkE2EMigrationSchemaV1.makeSchema(),
            configuration: .file(database.path),
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EMigratedAccountV1.self)]),
            security: .testingDisabled
        )
        defer { await initialContainer.shutdown() }
        let initialContext = initialContainer.testBaseContext()

        var alice = DatabaseFrameworkE2EMigratedAccountV1(
            name: "Alice Jones",
            email: "alice@example.com"
        )
        alice.id = "database-framework-migrated-alice"
        var bob = DatabaseFrameworkE2EMigratedAccountV1(
            name: "Bob Stone",
            email: "bob@example.com"
        )
        bob.id = "database-framework-migrated-bob"

        try initialContext.insert(alice)
        try initialContext.insert(bob)
        try await initialContext.save()
        try await initialContainer.installTestBaseSchemaSnapshot(for: Schema.Version(1, 0, 0))
        await initialContainer.shutdown()

        let migratedContainer = try await DBContainer.open(
            for: DatabaseFrameworkE2EMigrationSchemaV2.self,
            migrationPlan: DatabaseFrameworkE2EMigrationPlan.self,
            configuration: .file(database.path),
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EMigratedAccountV2.self)]),
            security: .testingDisabled
        )
        defer { await migratedContainer.shutdown() }
        try await migratedContainer.testBaseAdmin().migrateIfNeeded()
        let migratedVersion = try await migratedContainer.testBaseCurrentSchemaVersion()
        await migratedContainer.shutdown()

        let verificationContainer = try await DBContainer.open(
            for: DatabaseFrameworkE2EMigrationSchemaV2.makeSchema(),
            configuration: .file(database.path),
            runtimeConfiguration: try DatabaseFrameworkRuntime.configuration(
                executionIdentity: DatabaseExecutionRuntimeIdentity(
                    identifier: "database-tests",
                    revision: 1
                ),
                entityRuntimes: [try DatabaseFrameworkRuntime.entity(DatabaseFrameworkE2EMigratedAccountV2.self)]),
            security: .testingDisabled
        )
        defer { await verificationContainer.shutdown() }
        let verificationContext = verificationContainer.testBaseContext()

        let migratedAlice = try await verificationContext.fetch(DatabaseFrameworkE2EMigratedAccountV2.self)
            .where(DatabaseFrameworkE2EMigratedAccountV2.fields.fullName == "Alice Jones")
            .execute()
        let allMigrated = try await verificationContext.fetch(DatabaseFrameworkE2EMigratedAccountV2.self)
            .orderBy(DatabaseFrameworkE2EMigratedAccountV2.fields.fullName)
            .execute()

        #expect(migratedVersion == Schema.Version(2, 0, 0))
        #expect(migratedAlice.map { $0.id } == ["database-framework-migrated-alice"])
        #expect(migratedAlice.first?.email == "alice@example.com")
        #expect(migratedAlice.first?.age == 0)
        #expect(allMigrated.map { $0.fullName } == ["Alice Jones", "Bob Stone"])
    }
}
#endif
