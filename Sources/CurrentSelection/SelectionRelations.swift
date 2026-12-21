/// Permanent ordered records. Neither physical row addresses nor index
/// entries depend on a publication number or a display ordinal.
public enum SelectionRelations {
    public static var schema: [String] { [
        "CREATE TABLE members(id TEXT PRIMARY KEY, ordering TEXT NOT NULL, category TEXT NOT NULL, flag INTEGER NOT NULL CHECK(flag IN (0,1)), latitude REAL, longitude REAL, CHECK((latitude IS NULL)=(longitude IS NULL)), CHECK(latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180)) STRICT, WITHOUT ROWID",
        "CREATE INDEX ordered_members ON members(ordering,id)",
        "CREATE TABLE periods(id TEXT REFERENCES members(id) ON DELETE CASCADE, ordinal INTEGER, first INTEGER NOT NULL, last INTEGER NOT NULL, CHECK(first BETWEEN 0 AND 99999999 AND last BETWEEN first AND 99999999), PRIMARY KEY(id,ordinal)) STRICT, WITHOUT ROWID",
        "CREATE INDEX widest_period ON periods(last-first)",
        "CREATE INDEX active_periods ON periods(first,last)",
        "CREATE TABLE labels(id TEXT REFERENCES members(id) ON DELETE CASCADE, label TEXT, ordering TEXT NOT NULL, PRIMARY KEY(id,label)) STRICT, WITHOUT ROWID",
        "CREATE INDEX matching_labels ON labels(label,ordering,id)",
        "CREATE TABLE payloads(id TEXT REFERENCES members(id) ON DELETE CASCADE, name TEXT, digest TEXT NOT NULL, body TEXT NOT NULL CHECK(json_valid(body)), PRIMARY KEY(id,name)) STRICT, WITHOUT ROWID",
        "CREATE TABLE collection_head(singleton INTEGER PRIMARY KEY CHECK(singleton=1), revision TEXT NOT NULL, size INTEGER NOT NULL CHECK(size>=0), receipt TEXT NOT NULL, format INTEGER NOT NULL CHECK(format=2)) STRICT",
    ] }

    public static var save: [String] { [
        "INSERT INTO members VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET ordering=excluded.ordering,category=excluded.category,flag=excluded.flag,latitude=excluded.latitude,longitude=excluded.longitude WHERE (ordering,category,flag,latitude,longitude) IS NOT (excluded.ordering,excluded.category,excluded.flag,excluded.latitude,excluded.longitude)",
        "DELETE FROM periods WHERE id=? AND ordinal>=json_array_length(?)",
        "INSERT INTO periods SELECT ?1,key,json_extract(value,'$[0]'),json_extract(value,'$[1]') FROM json_each(?2) WHERE true ON CONFLICT(id,ordinal) DO UPDATE SET first=excluded.first,last=excluded.last WHERE (first,last) IS NOT (excluded.first,excluded.last)",
        "DELETE FROM labels WHERE id=? AND label NOT IN (SELECT value FROM json_each(?))",
        "INSERT INTO labels SELECT ?1,value,(SELECT ordering FROM members WHERE id=?1) FROM json_each(?2) WHERE true ON CONFLICT(id,label) DO UPDATE SET ordering=excluded.ordering WHERE ordering<>excluded.ordering"
    ] }

    public static var remove: String { "DELETE FROM members WHERE id=?" }
    public static var head: String { "SELECT revision,size,receipt FROM collection_head WHERE singleton=1 AND format=2" }
    public static var replaceHead: String {
        "UPDATE collection_head SET revision=?,size=?,receipt=? WHERE singleton=1 AND revision=? AND size=? RETURNING revision"
    }
    public static var put: String {
        "INSERT INTO payloads VALUES(?,?,?,?) ON CONFLICT(id,name) DO UPDATE SET digest=excluded.digest,body=excluded.body WHERE digest<>excluded.digest"
    }
    public static var erase: String { "DELETE FROM payloads WHERE id=? AND name=?" }
    public static var documents: String { "SELECT name,digest,body FROM payloads WHERE id=? ORDER BY name" }

    public static func identifiers(continuing: Bool, overlap: Bool, labels: Int) -> String {
        let seek = continuing ? "(m.ordering,m.id)>(?1,?2)" : "1"
        var index = continuing ? 3 : 1
        var probes = [String]()
        var predicate = seek
        if overlap {
            probes.append("SELECT id FROM periods INDEXED BY active_periods WHERE first BETWEEN (?\(index)-(SELECT max(last-first) FROM periods INDEXED BY widest_period)) AND ?\(index+1) AND last>=?\(index)")
            predicate += " AND EXISTS(SELECT 1 FROM periods p WHERE p.id=m.id AND p.last>=?\(index) AND p.first<=?\(index+1))"
            index += 2
        }
        let anchor = index
        for _ in 0..<labels {
            probes.append("SELECT id FROM labels INDEXED BY matching_labels WHERE label=?\(index)")
            predicate += " AND EXISTS(SELECT 1 FROM labels t WHERE t.id=m.id AND t.label=?\(index))"
            index += 1
        }
        let page = " ORDER BY m.ordering,m.id LIMIT ?\(index)"
        let ordered = labels == 0
            ? "SELECT m.id,m.ordering FROM members m INDEXED BY ordered_members WHERE "
            : "SELECT m.id,m.ordering FROM labels m INDEXED BY matching_labels WHERE m.label=?\(anchor) AND "
        if labels == 1 && !overlap { return ordered + seek + page }
        if probes.isEmpty { return ordered + seek + page }
        // Probe at most one page plus a sentinel per condition. A sparse
        // candidate set drives point reads. Broad searches retain index order.
        let candidates = probes.map {
            "SELECT json_group_array(id) AS ids FROM (" + $0 + " LIMIT 31) HAVING count(*)<=30"
        }.joined(separator: " UNION ALL ")
        let choice = "WITH candidate AS MATERIALIZED (" + candidates + " LIMIT 1) "
        let sparse = "SELECT m.id,m.ordering FROM members m WHERE m.id IN (SELECT value FROM json_each((SELECT ids FROM candidate))) AND "
        return choice + "SELECT * FROM (" + sparse + predicate + page + ") UNION ALL SELECT * FROM (" +
            ordered + predicate + " ORDER BY m.ordering,m.id LIMIT CASE WHEN EXISTS(SELECT 1 FROM candidate) THEN 0 ELSE ?\(index) END)"
    }
}

extension SelectionRelations {
    public static var payload: String {
        "SELECT body AS json_document FROM payloads WHERE id=? AND name=?"
    }
    public static func orderedIDs(offset:Int, limit:Int) -> String {
        "SELECT id FROM members ORDER BY ordering,id LIMIT \(max(0,limit)) OFFSET \(max(0,offset))"
    }
}

extension SelectionRelations {
    public static var nestedPayload: String {
        "SELECT json_set(body,?3,json(json_extract(body,?3))) AS json_document FROM payloads WHERE id=?1 AND name=?2"
    }
}

extension SelectionRelations {
    public static var group: String {
        "SELECT json_extract(documents,?2) AS json_primary,json_extract(documents,?3) AS json_local,json_extract(documents,?4) AS json_occurrences FROM document_groups WHERE id=?1"
    }
    public static var byLabel: String { "SELECT id FROM labels WHERE label=? LIMIT 2" }
}

extension SelectionRelations {
    /// The first three parameters describe the projection. The remaining
    /// bindings are nonempty identifiers in request order, padded with "".
    public static var orderedDocuments: String {
        let keys = (4...33).map { "(?"+String($0)+")" }.joined(separator:",")
        return """
        SELECT /*batch*/ d.id AS batchKey,json_extract(documents,?1) AS json_primary,
          json_extract(documents,?2) AS json_local,json_extract(documents,?3) AS json_occurrences
        FROM (VALUES \(keys)) CROSS JOIN document_groups d ON d.id=column1 WHERE column1<>''
        """
    }
}

extension SelectionRelations {
    /// The values table drives at most one primary key probe per nonempty slot.
    static var requestedMembers: String {
        let slots = Array(repeating: "(?)", count: 30).joined(separator: ",")
        return "SELECT m.id FROM (VALUES \(slots)) CROSS JOIN members m ON m.id=column1 WHERE column1<>''"
    }
}

extension SelectionRelations {
    /// Projects only the requested field, preserving key order through the explicit slot.
    static var payloadFields: String {
        let slots = (0..<30).map { "(\($0),?)" }.joined(separator:",")
        return "SELECT p.id,json_extract(p.body,?) AS projected FROM (VALUES \(slots)) CROSS JOIN payloads p ON p.id=column2 AND p.name=? WHERE column2<>'' ORDER BY column1"
    }
}
