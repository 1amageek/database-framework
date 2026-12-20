public struct CollectionItem: Codable, Equatable, Sendable {
    public struct Payload: Codable, Equatable, Sendable {
        public let digest, body: String
        public init(digest: String, body: String) {
            self.digest = digest
            self.body = body
        }
    }
    public let member: SelectionMember
    public let documents: [String:Payload]
    public init(member: SelectionMember, documents: [String:Payload] = [:]) {
        self.member = member
        self.documents = documents
    }
}
