import StoragePublication

typealias Member = PublicationStorage.Member

/// Resolve identity before assigning positions in the new immutable order.
/// An ordinal mismatch marks a record as changed. Matching surviving
/// children alone cannot detect a deleted suffix, so compare counts too.
struct SelectionDelta {
    enum Failure: Error { case inconsistentIdentity }
    let sources: [Int?]
    let removed: Set<String>

    init(previous: [Member], current: [Member], changedChildren: Set<String>) throws {
        var indices = [String:Int]()
        for (rank, member) in previous.enumerated() {
            guard !member.id.isEmpty, indices.updateValue(rank,forKey:member.id) == nil else {
                throw Failure.inconsistentIdentity
            }
        }
        var seen = Set<String>()
        var placements = [Int?]()
        placements.reserveCapacity(current.count)
        for member in current {
            guard !member.id.isEmpty, seen.insert(member.id).inserted else { throw Failure.inconsistentIdentity }
            let prior = indices.removeValue(forKey:member.id)
            placements.append(prior.flatMap {
                !changedChildren.contains(member.id) && previous[$0].children == member.children ? $0 : nil
            })
        }
        guard changedChildren.isSubset(of:seen) else { throw Failure.inconsistentIdentity }
        removed = Set(indices.keys)
        sources = placements
    }
}
