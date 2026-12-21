import DatabaseTypes
@_spi(DatabaseExecution) import DatabaseWire
import RelationStore

/// One current collection read within a synchronous, revision-pinned execution.
public struct CollectionReader {
    public enum Failure: Error { case invalidRequest, incomplete, invalidCursor }
    public let revision: String
    public let receipt: String
    public let count: Int

    /// Observes the active revision before using any derived result.
    public init() throws {
        let row = try Self.single(Self.reusable(SelectionRelations.head))
        revision = try row.text("revision")
        receipt = try row.text("receipt")
        count = try row.number("size")
        guard count >= 0, !revision.isEmpty, !receipt.isEmpty else { throw Failure.incomplete }
    }

    static func reusable(_ statement: String) -> String {
        "SELECT /*reuse*/ " + statement.dropFirst(7)
    }

    static func single(_ statement: String, _ arguments: [String] = []) throws -> FieldObject {
        let result = try read(statement, arguments, maximum: 1)
        guard let row = result.first else { throw Failure.incomplete }
        return row
    }

    static func read(_ statement: String, _ arguments: [String], maximum: Int) throws -> [FieldObject] {
        let request = try ReadRequest(statement, arguments: arguments)
        let reply = try request.response()
        var reader = DatabaseWireReader(ByteString(reply))
        let value = try FieldValue(from: &reader)
        try reader.ensureFullyRead()
        guard case .array(let rows) = value, rows.count <= maximum else { throw Failure.incomplete }
        return try rows.map {
            guard case .object(let record) = $0 else { throw Failure.incomplete }
            return record
        }
    }

    /// Resolves a label expected to name at most one member.
    public func identifier(for term: String) throws -> String? {
        let result = try Self.read(SelectionRelations.byLabel, [term], maximum: 1)
        return try result.first?.text("id")
    }

    /// Loads one named document with an optional structured field.
    public func document(_ id: String, named name: String, expanding field: String? = nil) throws -> FieldObject? {
        var arguments = [id,name]
        if let field { arguments.append(try Self.path([field])) }
        let result = try Self.read(field == nil ? SelectionRelations.payload : SelectionRelations.nestedPayload,
                                   arguments, maximum: 1)
        guard let row = result.first else { return nil }
        guard case .object(let object) = row["document"] else { throw Failure.incomplete }
        return object
    }

    static func path(_ fields: [String]) throws -> String {
        guard !fields.isEmpty, fields.allSatisfy({ field in
            !field.isEmpty && field.utf8.allSatisfy { (48...57).contains($0) || (65...90).contains($0)
                || (97...122).contains($0) || $0 == 95 || $0 == 58 || $0 == 45 }
        }) else { throw Failure.invalidRequest }
        return "$." + fields.joined(separator: ".")
    }

    /// Projects an ordered group of primary and localized documents with one related field.
    public func documents(_ ids:[String], primary:String, localized:String, related:[String],
                          visit: (String,FieldObject,FieldObject,FieldValue?) throws -> Void) throws {
        guard ids.count <= 200, !ids.contains("") else { throw Failure.invalidRequest }
        let fields = try [Self.path([primary]), Self.path([localized]), Self.path(related)]
        for start in stride(from:0,to:ids.count,by:30) {
            let keys = ids[start..<min(start+30,ids.count)]
            let args = fields + keys + Array(repeating:"",count:30-keys.count)
            let rows = try Self.read(SelectionRelations.orderedDocuments,args,maximum:keys.count)
            guard rows.count == keys.count else { throw Failure.incomplete }
            for (id,row) in zip(keys,rows) {
                guard row["batchKey"] == .string(id),case .object(let record) = row["primary"],
                      case .object(let local) = row["local"] else { throw Failure.incomplete }
                try visit(id,record,local,row["occurrences"])
            }
        }
    }
}

extension FieldObject {
    func text(_ key:String) throws -> String {
        guard case .string(let value) = self[key] else { throw CollectionReader.Failure.incomplete }
        return value
    }

    func number(_ key:String) throws -> Int {
        guard case .int64(let value) = self[key], let n = Int(exactly:value) else {
            throw CollectionReader.Failure.incomplete
        }
        return n
    }
}

extension CollectionReader {
    /// Returns membership for a bounded set of requested keys without reading any document bodies.
    public func existingIDs(in keys: [String]) throws -> Set<String> {
        guard (1...64).contains(keys.count), Set(keys).count == keys.count, !keys.contains("") else {
            throw Failure.invalidRequest
        }
        var matches = Set<String>()
        for start in stride(from:0,to:keys.count,by:30) {
            let batch = Array(keys[start..<min(start+30,keys.count)])
            let rows = try Self.read(SelectionRelations.requestedMembers,
                                     batch + Array(repeating:"",count:30-batch.count),maximum:batch.count)
            for row in rows {
                let id = try row.text("id")
                guard batch.contains(id), matches.insert(id).inserted else { throw Failure.incomplete }
            }
        }
        return matches
    }
}

extension CollectionReader {
    /// Projects a required text field for an ordered page of separate documents.
    public func textValues(_ field:String, in document:String, for ids:[String]) throws -> [String] {
        guard ids.count <= 30, !ids.contains(""), !document.isEmpty else { throw Failure.invalidRequest }
        if ids.isEmpty { return [] }
        let path = try Self.path([field])
        let arguments = [path] + ids + Array(repeating:"", count:30-ids.count) + [document]
        let rows = try Self.read(SelectionRelations.payloadFields,arguments,maximum:ids.count)
        guard rows.count == ids.count else { throw Failure.incomplete }
        return try zip(ids,rows).map { id, row in
            guard row["id"] == .string(id) else { throw Failure.incomplete }
            return try row.text("projected")
        }
    }
}
