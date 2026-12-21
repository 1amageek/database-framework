import DatabaseKit
import StorageKit

extension DatabaseContext {
    /// Install declared access paths on an isolated, already restored model.
    /// This operation does not manufacture missing selection data.
    @_spi(Migration)
    public func prepareSelectionIndexes<Model: Persistable>(for model: Model.Type) async throws {
        guard !model.hasDynamicDirectory else { throw QueryPageError.unsupportedSelection }
        let policy = try readPolicy()
        try policy.authorizeList(entityName:model.persistableType,limit:nil,offset:nil,orderBy:nil)
        guard let runtime = policy.entityRuntime(named:model.persistableType),
              let layout = try ScalarLayout.selection(for:runtime,engine:container.engine),
              layout.isIndex, !layout.indexes.isEmpty else { throw QueryPageError.unsupportedSelection }
        try await withTransaction(configuration:.batch) { transaction in
            let access = transaction.storageAccess
            guard let store = try await self.container.readStore(for:model,path:DirectoryPath<Model>(),
                readPolicy:policy,transaction:access) else { return }
            let rows = try await ScalarRows(layout,items:store.itemSubspace,transaction:access)
            try await rows.validateCoverage(in:store.itemSubspace)
            if rows.initialRevision != nil {
                try await rows.execute(.create(unique: [], indexes: layout.indexes), refreshStatistics: true)
            }
        }
    }
}
