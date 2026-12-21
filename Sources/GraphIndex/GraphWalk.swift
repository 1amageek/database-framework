/// Bounded traversal of one immutable named graph. Each edge is returned
/// with its stable record identity, even when several share one triple.
public enum GraphWalk {
    public enum Failure: Error { case invalidBudget, exhausted, inconsistentIndex, invalidCursor }

    public struct Scope: Sendable, Equatable {
        public let graph: String
        public let predicate: String
        public let incoming: Bool

        public init(graph: String, predicate: String, incoming: Bool) {
            self.graph = graph
            self.predicate = predicate
            self.incoming = incoming
        }
    }

    public struct Arc<Record: Sendable>: Sendable {
        public let destination: String
        public let record: Record
        public let bytes: Int
        public init(destination: String, record: Record, bytes: Int) {
            self.destination = destination
            self.record = record
            self.bytes = bytes
        }
    }

    fileprivate struct Branch<Record: Sendable>: Sendable {
        let node: String
        let visited: Set<String>
        let path: [Record]
        let cost: Int
    }

    /// An in-process continuation. No database handle or transaction escapes.
    public struct Cursor<Record: Sendable>: Sendable {
        fileprivate let scope: Scope?
        fileprivate let start: String
        fileprivate let depth: Int
        fileprivate let edges: Int
        fileprivate let bytes: Int
        fileprivate var pending: [Branch<Record>]
        fileprivate var remaining: Int
        fileprivate var available: Int
    }

    public struct Page<Record: Sendable>: Sendable {
        public let values: [[Record]]
        public let next: Cursor<Record>?
    }

    public static func page<Record: Sendable>(
        in scope: Scope, from start: String, depth: Int, edges: Int, bytes: Int,
        size: Int, after cursor: Cursor<Record>? = nil,
        expand: (String, Int) async throws -> [Arc<Record>]
    ) async throws -> Page<Record> {
        guard !scope.graph.isEmpty, !scope.predicate.isEmpty else { throw Failure.invalidCursor }
        return try await traverse(scope, start, depth, edges, bytes, size, cursor, expand)
    }

    public static func paths<Record: Sendable>(
        from start: String, depth: Int, edges: Int, bytes: Int,
        expand: (String, Int) async throws -> [Arc<Record>]
    ) async throws -> [[Record]] {
        let page = try await traverse(nil, start, depth, edges, bytes, edges, nil, expand)
        guard page.next == nil else { throw Failure.exhausted }
        return page.values
    }

    private static func traverse<Record: Sendable>(
        _ scope: Scope?, _ start: String, _ depth: Int, _ edges: Int, _ bytes: Int,
        _ size: Int, _ cursor: Cursor<Record>?,
        _ expand: (String, Int) async throws -> [Arc<Record>]
    ) async throws -> Page<Record> {
        guard !start.isEmpty, depth > 0, edges > 0, bytes > 0, size > 0 else { throw Failure.invalidBudget }
        var state = cursor ?? Cursor<Record>(
            scope: scope, start: start, depth: depth, edges: edges, bytes: bytes,
            pending: [Branch(node: start, visited: [start], path: [], cost: 0)],
            remaining: edges, available: bytes)
        guard state.scope == scope, state.start == start, state.depth == depth,
              state.edges == edges, state.bytes == bytes else { throw Failure.invalidCursor }
        var output = [[Record]]()
        while output.count < size, let branch = state.pending.popLast() {
            if Task.isCancelled { throw CancellationError() }
            let arcs = try await expand(branch.node, state.remaining)
            guard arcs.count <= state.remaining else { throw Failure.exhausted }
            state.remaining -= arcs.count
            for arc in arcs.reversed() {
                guard arc.bytes > 0, arc.bytes <= state.available, !arc.destination.isEmpty else {
                    throw Failure.exhausted
                }
                state.available -= arc.bytes
                if branch.visited.contains(arc.destination) { continue }
                guard branch.path.count < depth, branch.cost <= state.available else { throw Failure.exhausted }
                state.available -= branch.cost
                state.pending.append(Branch(node: arc.destination,
                    visited: branch.visited.union([arc.destination]),
                    path: branch.path + [arc.record], cost: branch.cost + arc.bytes))
            }
            if !branch.path.isEmpty { output.append(branch.path) }
        }
        if Task.isCancelled { throw CancellationError() }
        return Page(values: output, next: state.pending.isEmpty ? nil : state)
    }
}
