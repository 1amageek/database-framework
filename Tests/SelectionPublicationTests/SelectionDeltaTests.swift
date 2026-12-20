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

@Test func successiveCutoversComposeToPhysicalMembers() throws {
    let original = ["A","B","C","D"].map { Member(id:$0,children:1) }
    let middle = [original[2],original[0],original[1],original[3]]
    let end = [original[3],original[0],original[2]]
    let a = String(repeating:"a",count:64)
    let b = String(repeating:"b",count:64)
    let c = String(repeating:"c",count:64)
    let first = try SelectionDelta.projection(previous:original,current:middle,source:a,revision:b,width:30)
    let second = try SelectionDelta.projection(previous:middle,current:end,source:b,revision:c,width:30)
    let expected = try SelectionDelta.projection(previous:original,current:end,source:a,revision:c,width:30)
    let composed = try SelectionDelta.compose(first.descriptor,with:second.descriptor)
    #expect(composed == expected.descriptor)
    #expect(throws: SelectionDelta.Failure.self) {
        try SelectionDelta.compose(second.descriptor,with:first.descriptor)
    }
}
