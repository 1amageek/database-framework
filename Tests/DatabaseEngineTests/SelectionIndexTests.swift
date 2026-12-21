import DatabaseKit
@testable import DatabaseEngine
import Testing

struct SelectionIndexTests {
    @Test func declaredAccessPathReachesTheSelectionLayout() throws {
        let layout = try ScalarLayout(BootstrapIndexedEntity.schemaEntity, isIndex:true)
        #expect(layout.indexes == [[1]])
    }
}
