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

extension OperationCatalog {
    /// Registers a transaction's counter update and union of observed flags together.
    public mutating func registerContributions(
        _ name: String, state: HostedModel, flags: String, retain dimension: String,
        totals: HostedModel, counters: [(name: String, required: Int, any: Int)]
    ) throws {
        let commands = try state.contribution(flags:flags, retaining:dimension, totals:totals, counters:counters)
        var proposed = self
        try proposed.register(name + "Contribution",commands.increment)
        try proposed.register(name + "State",commands.merge)
        self = proposed
    }

    /// Registers the three bounded inspection forms as a single capability.
    public mutating func registerInspection(_ name: String) throws {
        var proposed = self
        try proposed.register(name + "First",StoreDiagnostics.page(after:false))
        try proposed.register(name + "Next",StoreDiagnostics.page(after:true))
        try proposed.register(name + "Keys",StoreDiagnostics.requestedValues)
        self = proposed
    }
}

extension OperationCatalog {
    /// Registers a bounded snapshot of eligible members ranked by two measured rates.
    public mutating func registerRates(
        _ name: String, members: HostedModel, through end: String, observations: HostedModel,
        member: String, policy: String, day: String, cohort: String, allowed: [String],
        trials: String, primary: String, secondary: String, limit: Int
    ) throws {
        let query = try members.standardizedRates(through:end, observations:observations,
            member:member, policy:policy, day:day, cohort:cohort, allowed:allowed,
            trials:trials, primary:primary, secondary:secondary, limit:limit)
        try register(name,query)
    }
}

extension OperationCatalog {
    /// A build-local command identity and its exact number of bound values.
    public struct TransactionCommand {
        public let name: String
        public let arity: Int
    }

    /// Returns the same order to the compiled caller and the metered connection.
    public func transactionCommands() throws -> [TransactionCommand] {
        try operations.sorted { $0.key < $1.key }.map { name, operation in
            try validate(name, arguments: operation.bindings)
            return TransactionCommand(name: name, arity: operation.bindings)
        }
    }
}
