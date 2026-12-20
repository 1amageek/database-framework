import Testing
@testable import SelectionPublication

@Test func stableMembersSurviveMovesAndRemovedChildrenInvalidateReuse() throws {
    let before = [Member(id:"A", children:1),Member(id:"B", children:3),Member(id:"C", children:1)]
    let after = [Member(id:"X", children:2),before[0],Member(id:"B", children:2)]
    let changes = try SelectionDelta(previous:before, current:after, changedChildren:[])
    #expect(changes.sources == [nil,0,nil])
    #expect(changes.removed == ["C"])
    let next = try SelectionDelta(previous:after, current:[before[0],after[0]], changedChildren:["A"])
    #expect(next.sources == [nil,0])
    #expect(next.removed == ["B"])
    #expect(throws: SelectionDelta.Failure.self) {
        try SelectionDelta(previous:before, current:[before[0],before[0]], changedChildren:[])
    }
}
