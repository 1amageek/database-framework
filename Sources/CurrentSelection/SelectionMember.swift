public struct SelectionMember: Equatable, Sendable, Codable {
    public let id, order, group: String
    public let flag: Bool
    public let latitude, longitude: Double?
    public let intervals: [ClosedRange<Int>]
    public let terms: [String]

    public init(id: String, order: String, group: String, flag: Bool, latitude: Double?, longitude: Double?,
                intervals: [ClosedRange<Int>], terms: [String]) {
        self.id = id
        self.order = order
        self.group = group
        self.flag = flag
        self.latitude = latitude
        self.longitude = longitude
        self.intervals = intervals
        self.terms = terms.sorted { $0.utf8.lexicographicallyPrecedes($1.utf8) }
    }
}
