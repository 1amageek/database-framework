import Foundation
import StoragePublication

extension SelectionDelta {
    static func projection(previous: [Member], current: [Member], source: String, revision: String, width: Int) throws -> KeyProjection {
        let delta = try SelectionDelta(previous:previous,current:current,changedChildren:[])
        var addresses = [Int?](repeating:nil,count:previous.count)
        for (rank, prior) in delta.sources.enumerated() {
            if let prior { addresses[prior] = rank }
        }
        var segments = [UInt32]()
        guard (1...1024).contains(width) else { throw Failure.inconsistentIdentity }
        var windows = [KeyProjection.Window]()
        var lower = 0
        while lower < addresses.count {
            guard let target = addresses[lower] else { lower += 1; continue }
            var end = lower+1
            while end<addresses.count && addresses[end]==target+(end-lower) { end += 1 }
            guard let first = UInt32(exactly:lower),let last = UInt32(exactly:end),let start = UInt32(exactly:target) else {
                throw Failure.inconsistentIdentity
            }
            segments += [first,last,start]
            let shift = target-lower
            // Co-locate the boundary identifiers with the modified data block.
            let firstPage = (((target+255)/256)*256+width-1)/width
            let afterLast = min(previous.count,end+shift)/width
            if shift != 0, firstPage < afterLast {
                windows.append(.init(first:firstPage,end:afterLast,shift:shift,width:width))
            }
            lower = end
        }
        guard source.utf8.count==64, revision.utf8.count==64, segments.count<=Int(UInt32.max)/4 else {
            throw Failure.inconsistentIdentity
        }
        var data = Data(("SPR1"+source+revision).utf8)
        for number in [UInt32(segments.count/3)] + segments {
            withUnsafeBytes(of:number.bigEndian) { data.append(contentsOf:$0) }
        }
        let instruction = data
        return KeyProjection(descriptor:data, windows:windows, width:width, compose:{ try compose($0,with:instruction) }, restore:{ try SelectionPublication.resolve($0) })
    }

    /// Compose source-to-parent and parent-to-target runs at publication time.
    /// A reader receives one descriptor, independent of the number of cutovers.
    static func compose(_ prior: Data, with next: Data) throws -> Data {
        func runs(_ data: Data) throws -> [(Int,Int,Int)] {
            guard data.count>=136, data.prefix(4)==Data("SPR1".utf8) else { throw Failure.inconsistentIdentity }
            func read(_ start: Int) -> Int {
                data[start..<(start+4)].reduce(0) { ($0<<8) | Int($1) }
            }
            guard read(132)*12+136==data.count else { throw Failure.inconsistentIdentity }
            return stride(from:136,to:data.count,by:12).map { (read($0),read($0+4),read($0+8)) }
        }
        let old = try runs(prior)
        let current = try runs(next)
        guard prior[68..<132]==next[4..<68] else { throw Failure.inconsistentIdentity }
        var mapped = [(Int,Int,Int)]()
        for (lower,upper,parent) in old {
            for (first,last,target) in current {
                let start = max(parent,first)
                let end = min(parent+upper-lower,last)
                if start>=end { continue }
                let beginning = lower+start-parent
                let address = target+start-first
                if let previous = mapped.last, previous.1 == beginning,previous.2+beginning-previous.0==address {
                    mapped[mapped.count-1].1 = lower+end-parent
                } else { mapped.append((beginning,lower+end-parent,address)) }
            }
        }
        var result = Data(prior.prefix(68))+next[68..<132]
        for n in [mapped.count]+mapped.flatMap({[$0.0,$0.1,$0.2]}) {
            guard let word = UInt32(exactly:n) else { throw Failure.inconsistentIdentity }
            withUnsafeBytes(of:word.bigEndian) { result.append(contentsOf:$0) }
        }
        return result
    }
}
