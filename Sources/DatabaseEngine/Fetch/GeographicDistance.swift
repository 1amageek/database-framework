import DatabaseKit
import DatabaseTypes
import DatabaseMath

public enum GeographicDistance {
    public static func meters(from: GeographicPoint, to: GeographicPoint) -> Double {
        let lat1 = from.latitude * .pi / 180
        let lat2 = to.latitude * .pi / 180
        let deltaLat = (to.latitude - from.latitude) * .pi / 180
        let deltaLon = (to.longitude - from.longitude) * .pi / 180
        let a = DatabaseMath.sine(deltaLat / 2)
        let b = DatabaseMath.sine(deltaLon / 2)
        let square = min(1.0, max(0.0, a * a + DatabaseMath.cosine(lat1) * DatabaseMath.cosine(lat2) * b * b))
        return 12_742_000 * DatabaseMath.arcTangent(
            y: DatabaseMath.squareRoot(square), x: DatabaseMath.squareRoot(1 - square))
    }
}

extension GeographicDistance {
    /// Bound each nonnegative haversine term separately over the entire cell.
    public static func mayIntersect(center: GeographicPoint, radius: QueryDistance,
                                    latitude: ClosedRange<Double>, longitude: ClosedRange<Double>) -> Bool {
        let angular = radius.meters / 6_371_000
        if angular >= .pi { return true }
        let dy = max(0, latitude.lowerBound - center.latitude, center.latitude - latitude.upperBound)
        var dx = 180.0
        for x in [center.longitude - 360, center.longitude, center.longitude + 360] {
            dx = min(dx, max(0, longitude.lowerBound - x, x - longitude.upperBound))
        }
        let poleward = min(90, max(abs(latitude.lowerBound), abs(latitude.upperBound)))
        let a = DatabaseMath.sine(dy * .pi / 360)
        let b = DatabaseMath.sine(dx * .pi / 360)
        let scale = DatabaseMath.cosine(center.latitude * .pi / 180) * DatabaseMath.cosine(poleward * .pi / 180)
        let limit = DatabaseMath.sine(angular / 2)
        return a * a + scale * b * b <= limit * limit + 16 * Double.ulpOfOne
    }
}
