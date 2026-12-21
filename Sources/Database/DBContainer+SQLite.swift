#if !os(WASI)
#if SQLITE && !DATABASE_MULTI_BASE
import DatabaseEngine
import SQLiteStorage
import StorageKit
import StorageKitSystemClock

extension DBContainer {
    /// Create a container backed by SQLite for on-device use.
    ///
    /// - Parameters:
    ///   - schema: The schema defining all entities
    ///   - path: File path for the SQLite database
    ///   - security: Security configuration (default: enabled)
    /// - Returns: A DBContainer backed by SQLite
    public static func sqlite(
        for schema: Schema,
        path: String,
        monotonicClock: any StorageMonotonicClock = SystemStorageClock(),
        wallClock: any WallClock,
        runtimeConfiguration: DatabaseRuntimeConfiguration,
        security: SecurityConfiguration = .enabled()
    ) async throws -> DBContainer {
        return try await DBContainer.open(
            for: schema,
            configuration: SQLiteStorageEngine.Configuration.file(path),
            monotonicClock: monotonicClock,
            wallClock: wallClock,
            runtimeConfiguration: runtimeConfiguration,
            security: security
        )
    }

    /// Opens a versioned file with a system monotonic clock and the supplied migration plan.
    public static func sqlite<S: VersionedSchema, P: SchemaMigrationPlan>(
        for schema: S.Type, migrationPlan: P.Type, path: String,
        wallClock: any WallClock, runtimeConfiguration: DatabaseRuntimeConfiguration,
        security: SecurityConfiguration = .enabled()
    ) async throws -> DBContainer {
        try await open(
            for: schema, migrationPlan: migrationPlan,
            configuration: SQLiteStorageEngine.Configuration.file(path),
            monotonicClock: SystemStorageClock(), wallClock: wallClock,
            runtimeConfiguration: runtimeConfiguration, security: security)
    }

    /// Create a container backed by in-memory SQLite (for testing).
    ///
    /// - Parameters:
    ///   - schema: The schema defining all entities
    ///   - security: Security configuration (default: enabled)
    /// - Returns: A DBContainer backed by in-memory SQLite
    public static func inMemory(
        for schema: Schema,
        monotonicClock: any StorageMonotonicClock,
        wallClock: any WallClock,
        runtimeConfiguration: DatabaseRuntimeConfiguration,
        security: SecurityConfiguration = .enabled()
    ) async throws -> DBContainer {
        return try await DBContainer.open(
            for: schema,
            configuration: SQLiteStorageEngine.Configuration.inMemory,
            monotonicClock: monotonicClock,
            wallClock: wallClock,
            runtimeConfiguration: runtimeConfiguration,
            security: security
        )
    }
}
#endif

#endif
