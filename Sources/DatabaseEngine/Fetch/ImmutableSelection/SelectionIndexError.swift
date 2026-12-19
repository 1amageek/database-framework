public enum SelectionIndexError: Error, Equatable {
    case occupiedStore
    case invalidEntry
    case accessDenied
    case unsupportedQuery
    case incompleteIndex
}
