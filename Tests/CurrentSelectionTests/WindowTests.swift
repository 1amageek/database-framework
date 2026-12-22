@_spi(Verification) import RelationStore
import Testing
import Foundation
@_spi(Verification) @testable import CurrentSelection

@Test func orderedSpatialWindowKeepsOneMemberPerMatch() throws {
    let db = try RelationStore(path: ":memory:")
    for sql in SelectionRelations.schema { try db.perform(sql) }
    try db.perform("INSERT INTO members VALUES('a','0','g',1,35,139),('z','1','g',1,34,139),('b','0','g',1,35,139),('c','2','g',0,50,140)")
    try db.perform("INSERT INTO periods SELECT id,0,1,3 FROM members")
    try db.perform("INSERT INTO periods VALUES('a',1,2,3)")
    let window = SelectionWindow(days: 2..<4,terms: [],bounds: nil,center: (34,139),radius: 150,reference:true)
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
        let window = SelectionWindow(days:4..<6,terms:[],bounds:nil,center:center,radius:nil,reference:true)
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
            let window = SelectionWindow(days:2..<5,terms:[],bounds:nil,center:center,radius:nil,reference:true)
            let expected = try db.rows(window.page(limit:19,offset:260),window.arguments.map(RelationStore.Value.text),limit:19)
            let query = WindowCoverage(days:2..<5,group:nil,flag:false,bounds:nil,center:center,radius:nil,
                                       lanes:[],limit:19,offset:260,multiple:count>280)
            let rows = try db.rows(query.statement,query.arguments.map(RelationStore.Value.text),limit:19)
            #expect(rows == expected)
        }
    }
}

@Test func spatialPagesSeekBeforeFiltering() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    let db = store.database
    let rows = (0..<740).map { i in
        SelectionMember(id:"p"+String(i),order:"z",group:"g",flag:true,
            latitude:i<700 ? -60:43,longitude:i%2 == 0 ? 179.9 : -179.9,intervals:[1...2,8...9],terms:[])
    }
    try store.save(rows,deleting:[])
    for radius:Double? in [nil,150] {
        let query = WindowCoverage(days:1..<2,group:"g",flag:true,bounds:[179,42,-179,44],
            center:(43,180),radius:radius,lanes:[],multiple:true)
        let args = query.arguments.map(RelationStore.Value.text)
        let result = try db.rows(query.statement,args,limit:30)
        #expect(result.count == 30 && result.first?.last == .integer(40))
        let plan = try db.rows("EXPLAIN QUERY PLAN "+query.statement,args,limit:500)
        let text = String(describing:plan)
        #expect(text.contains("SEARCH spatial_blocks"))
        #expect(!text.contains("SCAN window_pages"))
    }
}

@Test func spatialCountAndOrderFollowCorrectionsAndWithdrawal() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    func member(_ id:String,_ lat:Double?,_ lon:Double?,_ order:String) -> SelectionMember {
        SelectionMember(id:id,order:order,group:"g",flag:true,latitude:lat,longitude:lon,intervals:[2...4,7...10],terms:["rare"])
    }
    let db = store.database
    func check(_ expected:[String]) throws {
        let query = SelectionWindow(days:3..<4,terms:["rare"],bounds:[170,70,-170,90],center:(89,180),radius:500)
        let args = query.arguments.map(RelationStore.Value.text)
        for sql in [query.total,query.page(limit:10,offset:0),query.counts(first:3,last:3)] {
            let plan = try db.rows("EXPLAIN QUERY PLAN "+sql,args,limit:500)
            #expect(String(describing:plan).contains("SEARCH spatial_blocks USING PRIMARY KEY"))
        }
        #expect(try db.rows(query.total,args,limit:1) == [[.integer(Int64(expected.count))]])
        let page = try db.rows(query.page(limit:10,offset:0),args,limit:10)
        #expect(page.map { $0[0] } == expected.map(RelationStore.Value.text))
        let summary = try db.rows(query.counts(first:3,last:3),args,limit:1)
        #expect(summary == (expected.isEmpty ? [] : [[.integer(3),.text("g"),.integer(Int64(expected.count))]]))
    }
    try store.save([member("a",88,-179,"a"),member("b",nil,nil,"b")],deleting:[])
    try check(["a"])
    try store.save([member("a",0,1,"c"),member("b",88,179,"d")],deleting:[])
    try check(["b"])
    try store.save([member("a",88,179,"e")],deleting:[])
    try check(["b","a"])
    try store.save([member("b",nil,nil,"a")],deleting:["a"])
    try check([])
}

@Test func publicationRejectsCatalogsWithoutSpatialCoverage() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    try store.database.perform("INSERT INTO collection_head VALUES(1,'start',0,'verified',2)")
    #expect(try store.head().size == 0)
    try store.database.perform("DELETE FROM spatial_blocks WHERE north=91")
    #expect(throws:SelectionStore.Failure.self) { _ = try store.head() }
    try store.database.perform("DROP TABLE spatial_blocks")
    #expect(throws:RelationStore.Failure.self) { _ = try store.head() }
}

@Test func oneSpatialBlockNeedsNoSuccessorLookup() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    let item = SelectionMember(id:"sample",order:"1",group:"g",flag:false,latitude:35,longitude:139,intervals:[2...7],terms:[])
    try store.save([item],deleting:[])
    let db = store.database
    #expect(try db.rows(SpatialSelection.span,limit:1) == [[.integer(0),.integer(0)]])
    let window = WindowCoverage(days:2..<4,group:nil,flag:false,bounds:nil,center:(35,139),radius:1,lanes:[],multiple:false)
    let args = window.arguments.map(RelationStore.Value.text)
    let plan = try db.rows("EXPLAIN QUERY PLAN "+window.statement,args,limit:120)
    let seeks = plan.filter { String(describing:$0).contains("SEARCH spatial_blocks") }
    #expect(seeks.count == 1)
    #expect(try db.rows(window.statement,args,limit:1) == [[.text("sample"),.integer(1)]])
}

@Test func coveringFactsRetainExactIntervalsAndTermsAcrossChanges() throws {
    let store = try SelectionStore(path: ":memory:")
    try store.install()
    func save(_ term: String) throws {
        let member = SelectionMember(id: "a", order: "b", group: "solo", flag: true, latitude: 35,
            longitude: 139, intervals: [1...2, 2...3, 9...10], terms: [term])
        try store.save([member], deleting: [])
    }
    try save("included")
    let sql = "SELECT fact->>8, fact->>9 FROM window_facts WHERE id='a'"
    let before = try store.database.rows(sql, limit: 1)
    #expect(before == [[.text("[[1,2],[2,3],[9,10]]"), .text("{\"included\":1}")]])
    try save("new")
    let after = try store.database.rows(sql, limit: 1)
    #expect(after == [[.text("[[1,2],[2,3],[9,10]]"), .text("{\"new\":1}")]])
}

@Test func dailyFacetsAndInclusiveGroupsKeepExactMembership() throws {
    let store = try SelectionStore(path: ":memory:")
    try store.install()
    let member = SelectionMember(id: "a",order: "b",group: "solo",flag: false,latitude: 35,longitude: 139,
        intervals: [1...2,2...3,9...10],terms: ["district"])
    try store.save([member],deleting: [])
    for spatial in [false,true] {
        let query = WindowCoverage(days: 2..<6,group: "band",flag: false,bounds: nil,
            center: spatial ? (35,139) : nil,radius: spatial ? 1 : nil,lanes: [],multiple: false,
            labels: ["district"],includedGroups: ["solo"])
        let rows = try store.database.rows(query.statement,query.arguments.map(RelationStore.Value.text),limit: 30)
        #expect(rows == [[.text("a"),.integer(1)]])
        if !spatial {
            let q = try #require(query.dailyCounts(first: 1,lanes: ["solo","band"]))
            let counts = try store.database.rows(q.statement,q.arguments.map(RelationStore.Value.text),limit: 31)
            #expect(counts == [1,2,3,9,10].map { [.integer($0),.text("solo"),.integer(1)] })
        }
    }
}

@Test func datedTraversalAndLayoutIdentity() throws {
    let store = try SelectionStore(path: ":memory:")
    try store.install()
    let members = (0..<70).map { i in
        SelectionMember(id: String(i+100), order: "day", group: "category", flag: true,
                        latitude: nil, longitude: nil, intervals: [i...i], terms: [])
    }
    try store.save(members, deleting: [])
    let result = try store.database.rows(WindowCoverage.datedKeys(limit: 30), [.text("day"), .text("149")], limit: 30)
    #expect(result.count == 20)
    for (index,row) in result.enumerated() {
        let id = RelationStore.Value.text(String(index+150))
        #expect(row == [.text("day"),id,.integer(Int64(index+50)),id])
    }
    try store.database.perform("DROP TABLE collection_head")
    try store.database.perform("CREATE TABLE collection_head(singleton INTEGER PRIMARY KEY,revision TEXT,size INTEGER,receipt TEXT)")
    try store.database.perform("INSERT INTO collection_head VALUES(1,'old',70,'receipt')")
    #expect(throws: RelationStore.Failure.self) { _ = try store.head() }
}

@Test func coveredPhotoAndRotationSkipUnselectedRanks() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    var members = [SelectionMember]()
    for n in 1000..<2050 {
        let category = n % 2 == 0 ? "g" : "h"
        let photo = n % 3 != 0
        members.append(SelectionMember(id:String(n),order:String(n),group:category,flag:photo,latitude:nil,longitude:nil,intervals:[1...5],terms:[]))
    }
    try store.save(members,deleting:[])
    for seed:UInt32? in [nil,0,7,349,700] {
        let window = WindowCoverage(days:2..<4,group:nil,flag:true,bounds:nil,center:nil,radius:nil,
                                    lanes:["g","h"],longestPeriod:4,seed:seed,multiple:true)
        let result = try store.database.rows(window.statement,window.arguments.map(RelationStore.Value.text),limit:30)
        #expect(result.count == 30)
        #expect(result.first?.last == .integer(700))
        let reference = SelectionWindow(days:2..<4,terms:[],bounds:nil,center:nil,radius:nil,reference:true)
        let plan = seed.map { reference.rotatedPage(seed:$0,lanes:["g","h"],limit:30) } ?? (reference.page(limit:30,offset:0),reference.arguments)
        let sql = plan.0.replacingOccurrences(of:"FROM members m WHERE ",with:"FROM members m WHERE m.flag=1 AND ")
        let expected = try store.database.rows(sql,plan.1.map(RelationStore.Value.text),limit:30)
        #expect(result == expected)
        let dense = !window.statement.contains("jsonb_group_array(id) FILTER") && window.statement.contains("leaf_count")
        #expect(dense)
    }
}

@Test func projectedWindowsKeepOrderAndReportMissingDocuments() throws {
    let store = try SelectionStore(path: ":memory:")
    try store.install()
    let members = (100..<193).map { n in
        SelectionMember(id:String(n),order:String(n),group:"g",flag:true,latitude:nil,longitude:nil,intervals:[1...n],terms:[])
    }
    try store.save(members,deleting:[])
    let database = store.database
    try database.perform("INSERT INTO document_groups SELECT id,json_object('record',json_object('id',id)) FROM members WHERE id<>'134'")
    let keys = ["191","100","144","134"] + Array(repeating:"",count:26)
    let projected = try database.rows(SelectionRelations.orderedDocuments,
        (["$.record","$.record","$.record"]+keys).map(RelationStore.Value.text),limit:30)
    #expect(projected.map { $0[0] } == [.text("191"),.text("100"),.text("144")])
    var cursor: [RelationStore.Value] = [.text(""),.text(""),.text("-1")]
    var scanned: Int64 = 0
    var pages = [String]()
    while scanned < 93 {
        let input = cursor + [RelationStore.Value.text("130")] + Array(repeating:.text("$.record.id"),count:5)
        let result = try database.rows(WindowCoverage.datedProjection(limit:30),input,limit:1)
        guard let row = result.first, case .integer(let count) = row[0], count > 0,
              case .integer(let pos) = row[3], case .text(let entries) = row[4] else {
            Issue.record("Missing dated projection")
            return
        }
        scanned += count
        cursor = [row[1],row[2],.text(String(pos))]
        pages.append(entries)
    }
    #expect(scanned == 93)
    #expect(pages.count == 3)

    #expect(pages.first?.contains("[\"134\",1,134,null") == true)
    #expect(pages.last?.contains("[\"192\",1,192,") == true)
    let expired = ["","","-1","193"] + Array(repeating:"$.record.id",count:5)
    let empty = try database.rows(WindowCoverage.datedProjection(limit:30),expired.map(RelationStore.Value.text),limit:1)
    #expect(empty.first?[0] == .integer(93))
    #expect(empty.first?[4] == .text("[]"))
}

@Test func spatialDailyKeepsGapsAndParallelPeriods() throws {
    let db = try RelationStore(path: ":memory:")
    for sql in SpatialBlocks.schema { try db.perform(sql) }
    try db.perform("CREATE TABLE periods(id TEXT,first INTEGER,last INTEGER)")
    try db.perform(SpatialBlocks.populate(from:"SELECT json('[\"a\",\"g\",1,35,139,1,4,3,[[1,2],[2,2],[4,4]],{},\"0\"]') point"))
    let plan = WindowCoverage(days:1..<5,group:nil,flag:false,bounds:[130,30,140,40],center:nil,radius:nil,lanes:[],multiple:true)
    let daily = try #require(plan.dailyCounts(first:1,lanes:["g"]))
    let rows = try db.rows(daily.statement, daily.arguments.map(RelationStore.Value.text),limit:31)
    #expect(rows.map { $0[0] } == [.integer(1),.integer(2),.integer(4)])
    #expect(rows.allSatisfy { $0[2] == .integer(1) })
}

@Test func rotatedFilterKeepsTheSameTotalsAndDailyCells() throws {
    let store = try SelectionStore(path: ":memory:")
    try store.install()
    let a = SelectionMember(id:"a",order:"01",group:"red",flag:true,latitude:35,longitude:139,intervals:[1...2],terms:[])
    let b = SelectionMember(id:"b",order:"02",group:"blue",flag:true,latitude:36,longitude:138,intervals:[2...3],terms:[])
    let c = SelectionMember(id:"c",order:"03",group:"red",flag:true,latitude:nil,longitude:nil,intervals:[2...3],terms:[])
    try store.save([a,b,c],deleting:[])
    for box in [nil,[130.0,30,140,40]] {
        let plan = WindowCoverage(days:1..<4,group:nil,flag:true,bounds:box,center:nil,radius:nil,lanes:["red","blue"],seed:3,multiple:false)
        let total = try store.database.rows(plan.total,plan.filterArguments.map(RelationStore.Value.text),limit:1)
        #expect(total == [[.integer(box == nil ? 3 : 2)]])
        let daily = try #require(plan.dailyCounts(first:1,lanes:["red","blue"]))
        let cells = try store.database.rows(daily.statement,daily.arguments.map(RelationStore.Value.text),limit:6)
        #expect(cells.count == (box == nil ? 5 : 4))
        #expect(cells.contains([.integer(2),.text("red"),.integer(box == nil ? 2 : 1)]))
        #expect(cells.contains([.integer(3),.text("blue"),.integer(1)]))
    }
}

@Test func dailyWorkFollowsDistinctIntervalsInContainedBlocks() throws {
    let db = try RelationStore(path: ":memory:")
    for statement in SpatialBlocks.schema { try db.perform(statement) }
    try db.perform("CREATE TABLE periods(id TEXT,first INTEGER,last INTEGER)")
    try db.perform(SpatialBlocks.populate(from: """
        WITH RECURSIVE seq(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM seq WHERE i<1999)
        SELECT json_array(printf('%05d',i),'g',1,35,139,1+i%2,2+i%2,1) AS point FROM seq
        """))
    let query = WindowCoverage(days:1..<4,group:nil,flag:false,bounds:[125,26,149,46],center:nil,radius:nil,lanes:[])
    let daily = try #require(query.dailyCounts(first:1,lanes:["g"]))
    let measured = try db.measuredRows(daily.statement,daily.arguments.map(RelationStore.Value.text),limit:31)
    #expect(measured.rows == [[.integer(1),.text("g"),.integer(1000)],[.integer(2),.text("g"),.integer(2000)],[.integer(3),.text("g"),.integer(1000)]])
    #expect(measured.steps < 50000)
    let bounded = try #require(query.dailyCounts(first: 1, lanes: ["absent","g"], memberBound: 2000))
    let weighted = try db.measuredRows(bounded.statement, bounded.arguments.map(RelationStore.Value.text), limit: 62)
    #expect(weighted.rows == measured.rows)
    #expect(weighted.steps < 50000)
}

/// Mixed calendars must read the input page once, including members with gaps.
@Test func mixedDailyCountsConsumeOnePageOnce() throws {
    let store = try SelectionStore(path:":memory:")
    try store.install()
    let events = [
        SelectionMember(id:"a",order:"0",group:"g",flag:true,latitude:35,longitude:139,
                        intervals:[1...2, 2...2, 4...4],terms:[]),
        SelectionMember(id:"b",order:"1",group:"h",flag:true,latitude:35,longitude:139,
                        intervals:[2...2],terms:[])
    ]
    try store.save(events,deleting:[])
    for box in [nil,[120.0, 25.0, 150.0, 46.0]] {
        let plan = WindowCoverage(days:1..<5,group:nil,flag:false,bounds:box,
            center:nil,radius:nil,lanes:[],multiple:false)
        let query = try #require(plan.dailyCounts(first:1,lanes:["g","h"]))
        let values = query.arguments.map(RelationStore.Value.text)
        let cells = try store.database.rows(query.statement,values,limit:62)
        #expect(cells == [[.integer(1),.text("g"),.integer(1)],[.integer(2),.text("g"),.integer(1)],
                          [.integer(2),.text("h"),.integer(1)],[.integer(4),.text("g"),.integer(1)]])
        let steps = try store.database.rows("EXPLAIN QUERY PLAN "+query.statement,values,limit:500)
        let name = box == nil ? "window_pages" : "spatial_blocks"
        let sources = steps.filter { row in
            guard case .text(let detail) = row.last else { return false }
            return detail.contains(name)
        }
        // A spatial range uses one key seek for its upper fence and
        // one bounded traversal. Only the traversal evaluates members.
        if box != nil {
            #expect(sources.count == 2)
            #expect(sources.filter { row in
                guard case .text(let detail) = row.last else { return false }
                return detail.contains("north<?")
            }.count == 1)
        } else {
            #expect(sources.count == 1)
        }
    }
}

/// Every supported category count must fit the hosted aggregate budget.
@Test func categoryCountDoesNotMultiplyDailyAccumulators() throws {
    let store = try SelectionStore(path: ":memory:")
    try store.install()
    let lanes = (1...16).map { "group-\($0)" }
    let members = lanes.map { group in
        SelectionMember(id: group, order: group, group: group, flag: false, latitude: 35,
                        longitude: 139, intervals: [1...2, 2...2, 31...31], terms: ["featured"])
    }
    try store.save(members, deleting: [])
    for multiple in [true, false] {
        let plan = WindowCoverage(days: 1..<32, group: nil, flag: false, bounds: nil, center: nil,
                                  radius: nil, lanes: [], multiple: multiple, labels: ["featured"])
        for count in [1, 5, 16] {
            let categories = Array(lanes.prefix(count))
            let daily = try #require(plan.dailyCounts(first: 1, lanes: categories))
            let values = daily.arguments.map(RelationStore.Value.text)
            let instructions = try store.database.rows("EXPLAIN " + daily.statement, values, limit: 30000)
            let aggregates = instructions.filter { $0[1] == .text("AggStep") }.count
            #expect(aggregates <= 32, "Includes at most one extra aggregate for overlapping intervals")
            let cells = try store.database.rows(daily.statement, values, limit: 496)
            let expected: [[RelationStore.Value]] = [1, 2, 31].flatMap { day in
                categories.map { [.integer(day), .text($0), .integer(1)] }
            }
            #expect(cells == expected)
            let bounded = try #require(plan.dailyCounts(first: 1, lanes: categories, memberBound: members.count))
            let projected = try store.database.rows(bounded.statement, values, limit: 496)
            #expect(projected == expected)
        }
    }
}

/// The current publication must not sort input rows or nonempty calendar cells.
@Test func dailyProjectionAvoidsSortingBoundedCounts() throws {
    let store = try SelectionStore(path: ":memory:")
    try store.install()
    let groups = ["other", "b", "z", "a", "c"]
    let events = (0..<63).map { index in
        SelectionMember(id: "id-\(index)", order: "o", group: "c", flag: false, latitude: 35,
                        longitude: 139, intervals: [1...31, 3...5], terms: ["featured"])
    }
    try store.save(events, deleting: [])
    let plan = WindowCoverage(days: 1..<32, group: nil, flag: false, bounds: nil, center: nil,
                              radius: nil, lanes: [], multiple: false, labels: ["featured"])
    let query = try #require(plan.dailyCounts(first: 1, lanes: groups, memberBound: events.count))
    let arguments = query.arguments.map(RelationStore.Value.text)
    let instructions = try store.database.rows("EXPLAIN " + query.statement, arguments, limit: 30000)
    #expect(!instructions.contains { $0[1] == .text("SorterOpen") || $0[1] == .text("Sort") })
    let cells = try store.database.rows(query.statement, arguments, limit: 155)
    #expect(cells == (1...31).map { [.integer(Int64($0)), .text("c"), .integer(63)] })
    // Exercise an exact power of two, the top usable bit and the
    // wide-counter path against the original grouped implementation.
    for bound in [64, 490, 4095, 4096, 50000, Int.max] {
        let request = try #require(plan.dailyCounts(first: 1, lanes: groups, memberBound: bound))
        let other = try store.database.rows(request.statement, arguments, limit: 155)
        #expect(other == cells)
    }
}
