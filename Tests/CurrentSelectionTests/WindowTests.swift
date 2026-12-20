import RelationStore
import Testing
import Foundation
@testable import CurrentSelection

@Test func orderedSpatialWindowKeepsOneMemberPerMatch() throws {
    let db = try RelationStore(path: ":memory:")
    for sql in SelectionRelations.schema { try db.perform(sql) }
    try db.perform("INSERT INTO members VALUES('a','0','g',1,35,139),('z','1','g',1,34,139),('b','0','g',1,35,139),('c','2','g',0,50,140)")
    try db.perform("INSERT INTO periods SELECT id,0,1,3 FROM members")
    try db.perform("INSERT INTO periods VALUES('a',1,2,3)")
    let window = SelectionWindow(days: 2..<4,terms: [],bounds: nil,center: (34,139),radius: 150)
    let rows = try db.rows(window.page(limit: 2,offset: 0),window.arguments.map(RelationStore.Value.text),limit: 2)
    #expect(rows.map { $0[0] } == [.text("z"),.text("a")])
    #expect(rows.first?.last == .integer(3))
    let last = try db.rows(window.page(limit: 2,offset: 2),window.arguments.map(RelationStore.Value.text),limit: 1)
    #expect(last.first?.first == .text("b"))
}

@Test func windowIndexFollowsMovesEditsAndDeletion() throws {
    let store = try SelectionStore(path: ":memory:")
    try store.install()
    func row(_ id:String, _ order:String, _ day:Int) -> SelectionMember {
        SelectionMember(id:id,order:order,group:"g",flag:true,latitude:35,longitude:139,
                        intervals:[day...day,10...10],terms:[])
    }
    try store.save([row("a","a",1),row("b","b",2)],deleting:[])
    let db = store.database
    func matches() throws -> [RelationStore.Value] {
        try db.rows("SELECT json_extract(items,'$[0][0][0]'),json_extract(items,'$[0][0][5]') FROM window_leaves",limit:1).first ?? []
    }
    let before = try matches()
    #expect(before == [.text("a"),.integer(1)])
    try store.save([row("a","z",3)],deleting:[])
    let moved = try matches()
    #expect(moved == [.text("b"),.integer(2)])
    try store.save([row("a","z",4)],deleting:["b"])
    let changed = try matches()
    #expect(changed == [.text("a"),.integer(4)])
}

@Test func coveredWindowDoesNotFillGapsOrDisorderTies() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    let members = (0..<70).map { i in
        SelectionMember(id:"id"+String(i),order:"1",group:"g",flag:true,latitude:35,longitude:139,
                        intervals:i == 0 ? [1...2,8...9] : [1...9],terms:[])
    }
    try store.save(members,deleting:[])
    let window = WindowCoverage(days:4..<6,group:"g",flag:true,bounds:nil,center:(35,139),radius:1,lanes:[])
    let rows = try store.database.rows(window.statement,window.arguments.map(RelationStore.Value.text),limit:4)
    var masks = [UInt64](), distances = [String]()
    for row in rows {
        guard case .text(let value) = row[2],
              let scores = try JSONSerialization.jsonObject(with:Data(value.utf8)) as? [String],
              scores.count == 2,let mask = UInt64(scores[0]) else {
            throw WindowMatches.Failure.index
        }
        masks.append(mask)
        distances.append(scores[1])
    }
    let matches = try WindowMatches(masks)
    #expect(matches.total == 69)
    let nearest = try matches.nearest(distances,offset:30,limit:30)
    #expect(nearest == matches.page(offset:30,limit:30))
    #expect(matches.page(offset:0,limit:1) == [1])
}

@Test func resolutionReadsOnlyTheRequestedHalfOfAFence() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    try store.save([SelectionMember(id:"a",order:"z",group:"g",flag:false,latitude:nil,longitude:nil,
                      intervals:[0...1],terms:[])],deleting:[])
    let ids = try store.database.rows(WindowCoverage.resolve(Array(0..<30)),[.text("z"),.text("a")],limit:1)
    guard case .text(let data) = ids.first?.first else { throw WindowMatches.Failure.index }
    #expect(data.hasPrefix("[\"a\",null,"))
    #expect(data.split(separator:",").count == 30)
}

@Test func emptyAndDenseCoverageRespectMutations() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    func item(_ id:String,_ group:String,_ day:Int) -> SelectionMember {
        SelectionMember(id:id,order:id,group:group,flag:true,latitude:nil,longitude:nil,intervals:[day...day],terms:[])
    }
    try store.save([item("a","x",1),item("b","y",1)],deleting:[])
    func masks(_ day:Int) throws -> [[RelationStore.Value]] {
        let query = WindowCoverage(days:day..<(day+1),group:nil,flag:false,bounds:nil,center:nil,radius:nil,lanes:["x","y"])
        return try store.database.rows(query.statement,query.arguments.map(RelationStore.Value.text),limit:2)
    }
    #expect(try masks(2).isEmpty)
    #expect(try masks(1).first?.last == .text("[\"3\",\"1\",\"2\"]"))
    try store.save([item("b","x",1)],deleting:[])
    #expect(try masks(1).first?.last == .text("[\"3\",\"3\",\"0\"]"))
    try store.save([item("b","y",2)],deleting:[])
    #expect(try masks(2).first?.last == .text("[\"2\",\"0\",\"2\"]"))
}
