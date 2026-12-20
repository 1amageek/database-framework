/// A published record is immutable. The transformation is scoped to a
/// verified key family and reproduces the requested logical record exactly.
public enum PostingProjection {
    public enum Failure: Error { case invalid, corrupt }
    private static func checksum(_ bytes: [UInt8]) -> UInt32 {
        var residue = UInt32.max
        for byte in bytes.dropFirst(27) {
            residue ^= UInt32(byte)
            for _ in 0..<8 {
                residue = (residue >> 1) ^ (residue & 1 == 0 ? 0 : 0x82F63B78)
            }
        }
        return ~residue
    }

    public static func resolve(_ input: [UInt8]) throws(Failure) -> [UInt8] {
        guard input.starts(with:[83,80,82,49]) else { return input }
        var stages = [(Range<Int>,Range<Int>)]()
        var cursor = 0
        while input[cursor...].starts(with:[83,80,82,49]) {
            guard input.count-cursor >= 136, stages.count < 16 else { throw .invalid }
            let count = (132..<136).reduce(0) { ($0<<8) | Int(input[cursor+$1]) }
            guard count >= 0, count <= (input.count-cursor-136)/12 else { throw .invalid }
            let step = cursor..<(cursor+136+count*12)
            cursor = step.upperBound
            var ids = cursor..<cursor
            if input[cursor...].starts(with:[83,73,68,49]) {
                guard input.count-cursor>=12 else { throw .invalid }
                var n = 0
                for byte in input[(cursor+4)..<(cursor+12)] {
                    guard (48...57).contains(byte) else { throw .invalid }
                    n = n*10 + Int(byte-48)
                }
                cursor += 12
                guard n>0,n<=input.count-cursor else { throw .invalid }
                ids = cursor..<(cursor+n)
                cursor = ids.upperBound
            }
            stages.append((step,ids))
        }
        var output = Array(input[cursor...])
        for (stage,ids) in stages.reversed() {
            output = try apply(Array(input[stage]),record:output,identifiers:input[ids])
            if output.isEmpty { return [] }
        }
        return output
    }

    private static func apply(_ input: [UInt8], record: [UInt8], identifiers: ArraySlice<UInt8>) throws(Failure) -> [UInt8] {
        func integer(_ offset: Int) -> Int {
            (0..<4).reduce(0) { ($0 << 8) | Int(input[offset + $1]) }
        }
        func header(_ offset: Int) -> Int {
            (0..<4).reduce(0) { ($0 << 8) | Int(record[offset + $1]) }
        }
        let count = integer(132)
        var value = record
        guard value.count >= 150, value.starts(with:[73,84,69,77,1,0,0]),
              value[27..<31].elementsEqual([68,66,82,67]),
              header(19)==value.count-27,
              checksum(value)==UInt32(truncatingIfNeeded:header(23)) else { throw .corrupt }
        func size(_ offset: Int) -> Int {
            (0..<4).reversed().reduce(0) { ($0 << 8) | Int(value[offset + $1]) }
        }
        guard size(33)>=0, size(33)<value.count-60 else { throw .invalid }
        let identity = 60+size(33)
        guard identity>=60,identity+64<value.count,value[identity+64]==124,
              value[identity..<(identity+64)].elementsEqual(input[4..<68]) else { throw .invalid }
        value.replaceSubrange(identity..<(identity+64),with:input[68..<132])
        guard size(identity-4)>=65,size(identity-4)<=value.count-identity else { throw .invalid }
        let after = identity+size(identity-4)
        guard after>=identity+65, after+22<=value.count, value[(after+8)..<(after+13)].elementsEqual([119,111,114,100,115])
            else { throw .invalid }
        let first = after+22
        let words = size(first-4)
        guard words >= 0, words <= (value.count-first)/13 else { throw .invalid }
        func word(_ n: Int) -> UInt64 {
            let offset = first+n*13+5
            return (0..<8).reversed().reduce(UInt64(0)) { ($0 << 8) | UInt64(value[offset+$1]) }
        }
        func store(_ n: Int, _ bits: UInt64) {
            for i in 0..<8 { value[first+n*13+5+i] = UInt8(truncatingIfNeeded:bits >> (8*i)) }
        }
        func rank(_ prior: Int) -> Int? {
            var lo = 0, hi = count
            while lo < hi {
                let mid = (lo + hi)/2
                let address = 136+mid*12
                if prior < integer(address) { hi = mid }
                else if prior >= integer(address+4) { lo = mid+1 }
                else { return integer(address+8)+(prior-integer(address)) }
            }
            return nil
        }
        func project(_ lower: Int, _ upper: Int) -> Bool {
            guard lower>=0,upper<=words,lower<=upper,(upper-lower)%2==0 else { return false }
            var result = [Int:UInt64]()
            for index in stride(from:lower,to:upper,by:2) {
                guard word(index) < UInt64(Int.max/64) else { return false }
                let base = Int(word(index))*64
                var bits = word(index+1)
                while bits != 0 {
                    guard let mapped = rank(base+bits.trailingZeroBitCount) else { return false }
                    result[mapped/64, default:0] |= UInt64(1) << (mapped%64)
                    bits &= bits-1
                }
            }
            guard result.count == (upper-lower)/2 else { return false }
            for (i,pair) in result.sorted(by: { $0.key < $1.key }).enumerated() {
                store(lower+2*i,UInt64(pair.key))
                store(lower+2*i+1,pair.value)
            }
            return true
        }
        let suffix = value[(identity+65)..<after]
        if !identifiers.isEmpty {
            guard suffix.starts(with:[105,100,115,58]), words == 0, after+71<=value.count else { throw .invalid }
            let ids = identifiers.split(separator:0,omittingEmptySubsequences:false)
            guard ids.count == size(after+46), ids.count<=1024, size(after+41)==value.count-after-66 else { throw .invalid }
            func bytes(_ n: Int) -> [UInt8] { (0..<4).map {UInt8(truncatingIfNeeded:n>>($0*8))} }
            var fields = [UInt8]()
            for id in ids {
                guard !id.isEmpty else { throw .invalid }
                fields += bytes(id.count+5)
                fields.append(13)
                fields += bytes(id.count)
                fields += id
            }
            value.replaceSubrange((after+50)..<(value.count-21),with:fields)
            value.replaceSubrange((after+41)..<(after+45),with:bytes(fields.count+5))
            for offset in [11,19] {
                value.replaceSubrange(offset..<(offset+4),with:bytes(value.count-27).reversed())
            }
        } else if suffix.starts(with:[102,97,99,101,116,58]) {
            guard project(0,words) else { return [] }
        } else if suffix.starts(with:[99,101,108,108,58]) {
            var offset = 0
            while offset < words {
                guard offset+3<=words, word(offset+2)<=UInt64(words-offset-3) else { throw .invalid }
                let end = offset+3+Int(word(offset+2))
                guard project(offset+3,end) else { return [] }
                offset = end
            }
        } else if suffix.starts(with:[100,97,116,101,115]) {
            let tail = first + words*13
            guard tail+28<=value.count else { throw .invalid }
            let grouped = size(tail+24)>0
            var offset = 0
            while offset < words {
                var end = words
                if grouped {
                    guard word(offset)<=UInt64(words-offset-1) else { throw .invalid }
                    end = offset+1+Int(word(offset))
                    offset += 1
                }
                guard offset+4<=end,word(offset+3)<=UInt64(end-offset-4) else { throw .invalid }
                let split = offset+4+Int(word(offset+3))
                guard project(offset+4,split),project(split,end) else { return [] }
                offset = end
            }
        }
        let check = checksum(value)
        for i in 0..<4 { value[23+i]=UInt8(truncatingIfNeeded:check >> (24-8*i)) }
        return value
    }
}
