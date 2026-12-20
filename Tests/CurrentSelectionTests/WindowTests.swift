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
    for offset in [0,30,60,69] {
        let window = WindowCoverage(days:4..<6,group:"g",flag:true,bounds:nil,center:(35,139),radius:1,
                                    lanes:[],limit:30,offset:offset)
        let rows = try store.database.rows(window.statement,window.arguments.map(RelationStore.Value.text),limit:30)
        let expected = members.dropFirst().map(\.id).sorted().dropFirst(offset).prefix(30)
        #expect(rows == expected.map { [.text($0),.integer(69)] })
    }
}

@Test func emptyAndDenseCoverageRespectMutations() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    func item(_ id:String,_ group:String,_ day:Int) -> SelectionMember {
        SelectionMember(id:id,order:id,group:group,flag:true,latitude:nil,longitude:nil,intervals:[day...day],terms:[])
    }
    try store.save([item("a","x",1),item("b","y",1)],deleting:[])
    func matches(_ day:Int, _ group:String) throws -> [[RelationStore.Value]] {
        let query = WindowCoverage(days:day..<(day+1),group:group,flag:false,bounds:nil,center:nil,radius:nil,lanes:["x","y"])
        return try store.database.rows(query.statement,query.arguments.map(RelationStore.Value.text),limit:2)
    }
    #expect(try matches(2,"x").isEmpty)
    #expect(try matches(1,"x") == [[.text("a"),.integer(1)]])
    try store.save([item("b","x",1)],deleting:[])
    #expect(try matches(1,"x") == [[.text("a"),.integer(2)],[.text("b"),.integer(2)]])
    try store.save([item("b","y",2)],deleting:[])
    #expect(try matches(2,"y") == [[.text("b"),.integer(1)]])
}

@Test func spatialPageNeverExportsCandidateScores() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    let members = (0..<130).map { n in
        SelectionMember(id:String(1000+n),order:"1",group:"g",flag:true,latitude:35,longitude:139,
                        intervals:[1...9],terms:[])
    }
    try store.save(members,deleting:[])
    let query = WindowCoverage(days:4..<6,group:nil,flag:false,bounds:nil,center:(35,139),radius:nil,lanes:[])
    let rows = try store.database.rows(query.statement,query.arguments.map(RelationStore.Value.text),limit:30)
    #expect(rows.count == 30)
    #expect(rows.allSatisfy { $0.count == 2 && $0.last == .integer(130) })
    #expect(rows.first?.first == .text("1000"))
}

@Test func rotationAndSpatialQueriesMatchOrderedRelations() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    let groups = ["z","g","q"]
    let members = (0..<170).map { i in
        SelectionMember(id:String(1000+i),order:String(i%5),group:groups[i%3],flag:true,
                        latitude:34+Double(i%17)/40,longitude:139,
                        intervals:i%7 == 0 ? [1...1,7...8] : [1...9],terms:[])
    }
    try store.save(Array(members.reversed()),deleting:[])
    let db = store.database
    for center:(Double,Double)? in [nil,(34.1,139)] {
        let window = SelectionWindow(days:4..<6,terms:[],bounds:nil,center:center,radius:nil)
        for offset in [0,30,120,150] {
            let expected = try db.rows(window.page(limit:30,offset:offset),window.arguments.map(RelationStore.Value.text),limit:30)
            for multiple in [true,false] {
                let query = WindowCoverage(days:4..<6,group:nil,flag:true,bounds:nil,center:center,radius:nil,
                                           lanes:groups,limit:30,offset:offset,multiple:multiple)
                let actual = try db.rows(query.statement,query.arguments.map(RelationStore.Value.text),limit:30)
                #expect(actual == expected)
            }
        }
    }
    let window = SelectionWindow(days:4..<6,terms:[],bounds:nil,center:nil,radius:nil)
    for seed: UInt32 in [0,1,17,43,UInt32.max] {
        let canonical = window.rotatedPage(seed:seed,lanes:groups,limit:30)
        let expected = try db.rows(canonical.statement,canonical.arguments.map(RelationStore.Value.text),limit:30)
        for multiple in [true,false] {
            let query = WindowCoverage(days:4..<6,group:nil,flag:true,bounds:nil,center:nil,radius:nil,
                                       lanes:groups,limit:30,seed:seed,multiple:multiple)
            let actual = try db.rows(query.statement,query.arguments.map(RelationStore.Value.text),limit:30)
            #expect(actual == expected)
        }
    }
}

@Test func spatialSortAndIndependentBatchesPreserveTies() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    let db = store.database
    for count in [280,820] {
        let members = (0..<count).map { i in
            SelectionMember(id:String(1000+i),order:String(i%4),group:"group",flag:true,
                            latitude:34+Double(i%83)/100,longitude:139,intervals:[1...9],terms:[])
        }
        try store.save(members,deleting:[])
        let extent = try db.rows(WindowCoverage.span,limit:1)
        #expect(extent.first?.last == .integer(count == 280 ? 0 : 1))
        for center:(Double,Double)? in [nil,(34.1,139)] {
            let window = SelectionWindow(days:2..<5,terms:[],bounds:nil,center:center,radius:nil)
            let expected = try db.rows(window.page(limit:19,offset:260),window.arguments.map(RelationStore.Value.text),limit:19)
            let query = WindowCoverage(days:2..<5,group:nil,flag:false,bounds:nil,center:center,radius:nil,
                                       lanes:[],limit:19,offset:260,multiple:count>280)
            let rows = try db.rows(query.statement,query.arguments.map(RelationStore.Value.text),limit:19)
            #expect(rows == expected)
        }
    }
}
