import RelationStore

/// Public declaration of the fields a hosted operation can use.
public typealias HostedModel = RelationDefinition
public typealias StoreDiagnostics = StoreInspection

/// Fixed, deployment-local database commands. Values are supplied by the invoking session.
public struct OperationCatalog {
    public enum Failure: Error { case invalidName, duplicate, unknown, argumentCount }
    public private(set) var operations: [String:HostedModel.Operation] = [:]

    public init() {}

    /// Declares a single operation. No request may supply or alter its predicate.
    public mutating func register(_ name:String, _ operation:HostedModel.Operation) throws {
        guard HostedModel.accepts(name), !["__proto__","prototype","constructor"].contains(name)
        else { throw Failure.invalidName }
        guard operations[name] == nil else { throw Failure.duplicate }
        operations[name] = operation
    }

    public func validate(_ name:String, arguments:Int) throws {
        guard let operation = operations[name] else { throw Failure.unknown }
        guard operation.bindings == arguments else { throw Failure.argumentCount }
    }
}
