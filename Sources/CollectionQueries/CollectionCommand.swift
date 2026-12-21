import DatabaseTypes
@_spi(DatabaseExecution) import DatabaseWire

/// Transports a bounded command through a single current collection snapshot.
public enum CollectionCommand {
    public static func read(_ bytes: ByteString,
                            perform: (CollectionReader, FieldObject) throws -> FieldObject) throws -> ByteString {
        guard bytes.count <= 2_097_152 else { throw CollectionReader.Failure.invalidRequest }
        var reader = DatabaseWireReader(bytes)
        guard case .object(let request) = try FieldValue(from: &reader) else { throw CollectionReader.Failure.invalidRequest }
        try reader.ensureFullyRead()
        let snapshot = try CollectionReader()
        let result = try perform(snapshot, request)
        let output = try DatabaseWireWriter.encode { writer throws(DatabaseWireError) in
            try FieldValue.object(result).encode(into: &writer)
        }
        guard output.count <= 2_097_152 else { throw CollectionReader.Failure.incomplete }
        return output
    }
}
