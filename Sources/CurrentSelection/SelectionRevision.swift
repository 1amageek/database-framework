public struct SelectionRevision: Codable, Equatable, Sendable {
    public let revision, receipt: String
    public let size: Int
    public init(revision: String, receipt: String, size: Int) {
        self.revision = revision
        self.receipt = receipt
        self.size = size
    }
}
