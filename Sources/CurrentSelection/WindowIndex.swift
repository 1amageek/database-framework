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
        (SELECT (SELECT json_array(json(entries),max(lo),min(hi),max(parts),json_array_length(entries),json_group_object(category,mask),
                         coalesce(sum(photos),0),json_group_object(category,amount),json_group_object(category,photos),
                         CASE WHEN count(*) BETWEEN 1 AND 32 AND max(parts)=1 AND min(uniform)=1
                              THEN json_group_array(json_array(category,lo,hi,amount)) END)
                  FROM (SELECT json_extract(value,'$[1]') AS category,CAST(sum(1<<key) AS TEXT) AS mask,count(*) AS amount,sum(json_extract(value,'$[2]')) AS photos,
                               max(json_extract(value,'$[5]')) AS lo,min(json_extract(value,'$[6]')) AS hi,
                               max(json_extract(value,'$[7]')) AS parts,
                               min(value->>5)=max(value->>5) AND min(value->>6)=max(value->>6) AS uniform
                        FROM json_each(entries) GROUP BY 1))
         FROM (SELECT \(facts) AS entries LIMIT -1 OFFSET 0))
        """
    }
    static var restoreFrequencies: String {
        "UPDATE window_leaves SET items=" + summarized("json_extract(items,'$[0]')")
    }

    static var contents: String {
        summarized("(SELECT json_group_array(json(fact) ORDER BY pos) FROM "+OrderedLeaves.windowPositions+" CROSS JOIN window_facts f ON f.id=json_extract(NEW.entries,'$['||pos||'][1]') WHERE pos<json_array_length(NEW.entries))")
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
        "INSERT INTO window_facts SELECT id,json_array(id,category,flag,latitude,longitude,(SELECT min(first) FROM periods WHERE id=m.id),(SELECT max(last) FROM periods WHERE id=m.id),(SELECT count(*) FROM periods WHERE id=m.id),(SELECT json_group_array(json_array(first,last) ORDER BY ordinal) FROM periods WHERE id=m.id),(SELECT json_group_object(label,1 ORDER BY label) FROM labels WHERE id=m.id AND \(WindowCoverage.compactLabel))) FROM members m"
    }
    static var update: String {
        "INSERT INTO window_facts VALUES(?1,json_array(?1,?2,?3,?4,?5,?6,?7,?8,json(?9),json(?10))) ON CONFLICT(id) DO UPDATE SET fact=excluded.fact WHERE fact<>excluded.fact"
    }
    static var group: String {
        "INSERT INTO document_groups SELECT id,json_group_object(name,json(body)) FROM payloads WHERE id=?1 AND name IN (SELECT name FROM document_keys) GROUP BY id ON CONFLICT(id) DO UPDATE SET documents=excluded.documents WHERE documents<>excluded.documents"
    }
}

extension WindowIndex {
    static var spatialStorage: [String] {
        let source = "SELECT json_insert(f.fact,'$[#]',m.ordering) AS point FROM window_facts f JOIN members m ON m.id=f.id"
        let add = SpatialBlocks.insert(latitude:"NEW.latitude",longitude:"NEW.longitude",id:"NEW.id",
            point:"(SELECT json_insert(fact,'$[#]',NEW.ordering) FROM window_facts WHERE id=NEW.id)")
        let drop = SpatialBlocks.remove(latitude:"OLD.latitude",longitude:"OLD.longitude",id:"OLD.id")
        let change = SpatialBlocks.remove(latitude:"OLD.fact->>3",longitude:"OLD.fact->>4",id:"OLD.id")
        let replacement = SpatialBlocks.insert(latitude:"NEW.fact->>3",longitude:"NEW.fact->>4",id:"NEW.id",
            point:"json_insert(NEW.fact,'$[#]',(SELECT ordering FROM members WHERE id=NEW.id))")
        return SpatialBlocks.schema + [
            SpatialBlocks.populate(from:source),
            "CREATE TRIGGER locate_member AFTER INSERT ON members WHEN NEW.latitude IS NOT NULL BEGIN "+add+" END",
            "CREATE TRIGGER drop_location AFTER DELETE ON members WHEN OLD.latitude IS NOT NULL BEGIN "+drop+" END",
            "CREATE TRIGGER reorder_location AFTER UPDATE OF ordering ON members WHEN NEW.ordering<>OLD.ordering AND NEW.latitude IS NOT NULL BEGIN " +
                SpatialBlocks.remove(latitude:"NEW.latitude",longitude:"NEW.longitude",id:"NEW.id")+add+" END",
            "CREATE TRIGGER move_location AFTER UPDATE ON window_facts WHEN OLD.fact->>3 IS NOT NULL AND NEW.fact->>3 IS NOT NULL BEGIN "+change+replacement+" END",
            "CREATE TRIGGER clear_location AFTER UPDATE ON window_facts WHEN OLD.fact->>3 IS NOT NULL AND NEW.fact->>3 IS NULL BEGIN "+change+" END",
            "CREATE TRIGGER place_location AFTER UPDATE ON window_facts WHEN OLD.fact->>3 IS NULL AND NEW.fact->>3 IS NOT NULL BEGIN "+replacement+" END"
        ]
    }
}
