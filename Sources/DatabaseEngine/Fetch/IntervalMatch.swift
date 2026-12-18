import DatabaseKit
import DatabaseTypes

enum IntervalMatch {
    static func matches(_ stored: FieldValue, lower: FieldValue, upper: FieldValue) -> Bool? {
        func endpoint(_ value: FieldValue) -> Int64? {
            switch value {
            case .int32(let number): return Int64(number)
            case .int64(let number): return number
            case .int16(let number): return Int64(number)
            case .int8(let number): return Int64(number)
            default: return nil
            }
        }
        guard let start = lower.isNull ? Int64.min : endpoint(lower),
              let end = upper.isNull ? Int64.max : endpoint(upper), start <= end else { return nil }
        func overlaps(_ item: FieldValue) -> Bool? {
            guard case .object(let pair) = item, pair.count == 2,
                  let left = pair["lower"], let right = pair["upper"],
                  let first = endpoint(left), let last = endpoint(right), first <= last else { return nil }
            return first <= end && last >= start
        }
        if case .array(let entries) = stored {
            var found = false
            for item in entries {
                guard let match = overlaps(item) else { return nil }
                found = found || match
            }
            return found
        }
        return overlaps(stored)
    }
}
