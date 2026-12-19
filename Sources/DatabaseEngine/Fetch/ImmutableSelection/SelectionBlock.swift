import DatabaseKit

/// A schema-bound block of the immutable index. Applications supply the
/// directory and access policy of their publication.
public protocol SelectionBlock: Persistable where ID == String {
    var words: [Int64] { get set }
    var identifiers: [String] { get set }
    init(id: String, words: [Int64], identifiers: [String])
}
