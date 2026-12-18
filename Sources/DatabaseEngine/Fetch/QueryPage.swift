import StorageKit
import DatabaseKit
import DatabaseTypes

public struct QueryPage<Element: Sendable>: Sendable {
    public let items: [Element]
    public let totalCount: UInt64?
    public let nextCursor: QueryPageCursor?
}

/// A non-forgeable in-process continuation. No transaction or resource lease escapes.
public struct QueryPageCursor: Sendable {
    let sql: Bool
    let fingerprint: ByteString
    let fields: [FieldIdentity]
    let position: Int64
    let domain: StorageTransactionDomain
    let generation: UInt64
    let runtime: ByteString
    let authorization: AuthorizationContext
    let key: ByteString
    let values: [FieldValue]
    let offset: Int
}

public enum QueryPageError: Error, Equatable, Sendable {
    case invalidSize
    case conflictingWindow
    case invalidCursor
    case readPositionUnavailable
    case unsupportedSelection
    case invalidField(FieldIdentity)
}
