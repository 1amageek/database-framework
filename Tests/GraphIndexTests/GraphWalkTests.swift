import GraphIndex
import Testing

struct GraphWalkTests {
    @Test func parallelPathsSurviveCyclesAndIncompleteWorkThrows() async throws {
        let edges = [
            "claim": [GraphWalk.Arc(destination:"fact",record:1,bytes:1), .init(destination:"fact",record:2,bytes:1)],
            "fact": [.init(destination:"claim",record:3,bytes:1), .init(destination:"source",record:4,bytes:1)]
        ]
        let paths = try await GraphWalk.paths(from:"claim",depth:2,edges:6,bytes:8) { id,_ in edges[id] ?? [] }
        #expect(Set(paths) == [[1],[2],[1,4],[2,4]])
        for (depth,count,bytes) in [(1,6,8),(2,5,8),(2,6,7)] {
            await #expect(throws: GraphWalk.Failure.exhausted) {
                try await GraphWalk.paths(from:"claim",depth:depth,edges:count,bytes:bytes) { id,_ in edges[id] ?? [] }
            }
        }
    }
}

extension GraphWalkTests {
    @Test func resumptionBindsTheScopeAndPreservesRemainingWork() async throws {
        let arcs = [
            "a": [GraphWalk.Arc(destination: "b", record: 1, bytes: 1),
                  GraphWalk.Arc(destination: "b", record: 2, bytes: 1)],
            "b": [GraphWalk.Arc(destination: "c", record: 3, bytes: 1)]
        ]
        let scope = GraphWalk.Scope(graph: "one", predicate: "supports", incoming: false)
        let first = try await GraphWalk.page(in: scope, from: "a", depth: 2, edges: 4, bytes: 6,
                                             size: 1) { node, _ in arcs[node] ?? [] }
        let next = try #require(first.next)
        for changed in [GraphWalk.Scope(graph: "other", predicate: "supports", incoming: false),
                        GraphWalk.Scope(graph: "one", predicate: "supports", incoming: true)] {
            await #expect(throws: GraphWalk.Failure.invalidCursor) {
                try await GraphWalk.page(in: changed, from: "a", depth: 2, edges: 4, bytes: 6,
                                         size: 3, after: next) { _, _ in Issue.record("Crossed scope"); return [] }
            }
        }
        let rest = try await GraphWalk.page(in: scope, from: "a", depth: 2, edges: 4, bytes: 6,
                                            size: 3, after: next) { node, _ in
            #expect(node != "a")
            return arcs[node] ?? []
        }
        #expect(Set(first.values + rest.values) == [[1], [2], [1,3], [2,3]])
        #expect(rest.next == nil)
        let limited = try await GraphWalk.page(in: scope, from: "a", depth: 2, edges: 3, bytes: 6,
                                               size: 1) { node, _ in arcs[node] ?? [] }
        await #expect(throws: GraphWalk.Failure.exhausted) {
            try await GraphWalk.page(in: scope, from: "a", depth: 2, edges: 3, bytes: 6,
                                     size: 4, after: limited.next) { node, _ in arcs[node] ?? [] }
        }
    }
}
