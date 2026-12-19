import DatabaseKit
import DatabaseTypes

/// Immutable records whose visibility is uniform over the entire relation.
/// A row-dependent policy cannot grant this operation.
public protocol SelectionRecord: SecurityPolicy where ID == String {
    static func permitsSelection(in context: borrowing AuthorizationContext) -> Bool
    var selectionGroup: String { get }
    var selectionFlag: Bool { get }
    init(id: String, order: String, intervals: [ClosedRange<Int32>], terms: [String],
         group: String, flag: Bool, point: GeographicPoint?)
}
