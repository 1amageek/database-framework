import RelationStore

/// A window entry belongs to one ordered fence. Refresh it inside the
/// transaction that owns the member, before exposing the next revision.
enum WindowIndex {
    static var schema: [String] { [
        "CREATE TABLE window_facts(id TEXT PRIMARY KEY, fact TEXT NOT NULL) STRICT, WITHOUT ROWID",
        "CREATE TABLE window_leaves(a TEXT,b TEXT,items TEXT NOT NULL CHECK(json_valid(items)),slot INTEGER PRIMARY KEY,UNIQUE(a,b)) STRICT",
        "CREATE TABLE document_keys(name TEXT PRIMARY KEY) STRICT, WITHOUT ROWID",
        "CREATE TABLE document_groups(id TEXT PRIMARY KEY REFERENCES members(id) ON DELETE CASCADE, documents TEXT NOT NULL) STRICT, WITHOUT ROWID"
    ] + OrderedLeaves.batchStorage }
    private static func summarized(_ facts:String) -> String {
        """
        (SELECT (SELECT json_array(json(entries),max(lo),min(hi),max(parts),json_array_length(entries),json_group_object(category,mask))
                  FROM (SELECT json_extract(value,'$[1]') AS category,CAST(sum(1<<key) AS TEXT) AS mask,
                               max(json_extract(value,'$[5]')) AS lo,min(json_extract(value,'$[6]')) AS hi,
                               max(json_extract(value,'$[7]')) AS parts
                        FROM json_each(entries) GROUP BY 1))
         FROM (SELECT \(facts) AS entries))
        """
    }
    static var contents: String {
        summarized("(SELECT json_group_array(json(fact) ORDER BY j.key) FROM json_each(NEW.entries) j CROSS JOIN window_facts f ON f.id=json_extract(j.value,'$[1]'))")
    }
    static var replacement: String {
        summarized("json_set(json_extract(items,'$[0]'),'$['||(SELECT key FROM json_each(items,'$[0]') WHERE json_extract(value,'$[0]')=NEW.id)||']',json(NEW.fact))")
    }
    static var triggers: [String] { [
        "CREATE TRIGGER remove_window AFTER DELETE ON key_leaves BEGIN DELETE FROM window_leaves WHERE a=OLD.upper_order AND b=OLD.upper_id; END",
        "CREATE TRIGGER add_window AFTER INSERT ON key_leaves BEGIN INSERT INTO window_leaves VALUES(NEW.upper_order,NEW.upper_id,"+contents+","+OrderedLeaves.vacancy+"); SELECT CASE WHEN json_array_length(items,'$[0]')<>json_array_length(NEW.entries) THEN RAISE(ABORT,'incomplete window') END FROM window_leaves WHERE a=NEW.upper_order AND b=NEW.upper_id; END",
        "CREATE TRIGGER drop_fact AFTER DELETE ON members BEGIN DELETE FROM window_facts WHERE id=OLD.id; END",
        "CREATE TRIGGER change_fact AFTER UPDATE ON window_facts BEGIN UPDATE window_leaves SET items="+replacement+" WHERE (a,b)=(SELECT a,b FROM window_leaves WHERE (a,b)>=((SELECT ordering FROM members WHERE id=NEW.id),NEW.id) ORDER BY a,b LIMIT 1); END"
    ] }
    static var importFacts: String {
        "INSERT INTO window_facts SELECT id,json_array(id,category,flag,latitude,longitude,(SELECT min(first) FROM periods WHERE id=m.id),(SELECT max(last) FROM periods WHERE id=m.id),(SELECT count(*) FROM periods WHERE id=m.id)) FROM members m"
    }
    static var update: String {
        "INSERT INTO window_facts VALUES(?1,json_array(?1,?2,?3,?4,?5,?6,?7,?8)) ON CONFLICT(id) DO UPDATE SET fact=excluded.fact WHERE fact<>excluded.fact"
    }
    static var group: String {
        "INSERT INTO document_groups SELECT id,json_group_object(name,json(body)) FROM payloads WHERE id=?1 AND name IN (SELECT name FROM document_keys) GROUP BY id ON CONFLICT(id) DO UPDATE SET documents=excluded.documents WHERE documents<>excluded.documents"
    }
}
