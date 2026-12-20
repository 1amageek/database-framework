import Foundation
import StoragePublication

/// Publish an immutable selection from a verified DatabaseEngine import.
/// The input remains read-only. Visibility is granted by the owner's final
/// compare-and-switch transaction only after every frame was acknowledged.
public enum SelectionPublication {
    public static func resolve(_ value: Data) throws -> Data {
        guard value.starts(with:[83,80,82,49]) else { return value }
        return try Data(PostingProjection.resolve(Array(value)))
    }

    public typealias Audit = PublicationAudit
    public static let postingFamily = "facet:scope:"

    public static func prepare(base: URL, target: URL, previousRevision: String, previousDigest: String, revision: String,
                               source: String, destination: String, count: Int, incremental: Bool, identifierPageSize: Int,
                               stage: (PublicationStorage.Frame) throws -> Void) throws -> PublicationStorage.Mount {
        try PublicationStorage.prepare(base:base, file:target, baseline:previousRevision, baselineDigest:previousDigest, revision:revision,
            source:source, prefix:destination, total:count, postingFamily:postingFamily, pointFamily:postingFamily+"event:",
            incremental:incremental, projection: { prior, target in
                try SelectionDelta.projection(previous:prior,current:target,source:previousRevision,revision:revision,width:identifierPageSize)
            }, placement:{ previous, current, changed in
                let difference = try SelectionDelta(previous:previous,current:current,changedChildren:changed)
                return try BlockChanges(sourceCount:previous.count,positions:difference.sources)
            }, emit:stage)
    }

    /// One-time migration of a previously normalized generation.
    public static func initialBlocks(prefix: String, count: Int, terms: Int)
        -> (definition: String, populate: String, validate: String) {
        PublicationStorage.coveringIndex(prefix:prefix,total:count,terms:terms)
    }
}

extension SelectionPublication {
    public static func defaultReader(source: String) -> [String:String] {
        PublicationStorage.defaultReader(source:source)
    }
}
