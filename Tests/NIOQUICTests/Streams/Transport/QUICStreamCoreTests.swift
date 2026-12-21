//===----------------------------------------------------------------------===//
//
// This source file is part of the SwiftNIO open source project
//
// Copyright (c) 2026 Apple Inc. and the SwiftNIO project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of SwiftNIO project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

#if DEBUG  // These tests rely on debug only API.

import NIOCore
import NIOQUICHelpers
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork
import Testing

@_spi(Essentials) @_spi(ProtocolProvider) @testable import NIOQUIC

@available(anyAppleOS 27, *)
extension QUICStreamCore {
    fileprivate mutating func hold(_ chunks: [String]) {
        var frames = FrameArray()

        for chunk in chunks {
            frames.add(frame: Frame(copyBuffer: Array(chunk.utf8)))
        }

        self._forTesting_addUndeliveredReads(frames)
    }

    fileprivate var holdsNothing: Bool {
        !self._forTesting_hasUndeliveredReads
    }

    fileprivate mutating func expectFlushRefused(fin: Bool) {
        do {
            _ = try self.flush(fin: fin)
            Issue.record("Expected flush to be refused")
        } catch {
            ()  // Refused, as expected.
        }
    }

    /// Reads, with a stack that has nothing more to hand over.
    fileprivate mutating func read(
        minContiguous: Int,
        _ body: (_ span: borrowing RawSpan) -> Int
    ) -> QUICStreamReadOutcome {
        self.read(minContiguous: minContiguous, pull: { FrameArray() }, body)
    }

    /// A core for a bidirectional stream the stack has assigned an ID.
    fileprivate static func connected() -> QUICStreamCore {
        var core = QUICStreamCore(id: nil)
        _ = core.connected(id: QUICStreamID(rawValue: 0), direction: .bidirectional)
        return core
    }
}

@available(anyAppleOS 27, *)
extension FrameArray {
    /// The frames' bytes, and whether the last frame carries the FIN. Finalizes the frames.
    fileprivate mutating func takeContents() -> (bytes: String, fin: Bool) {
        var bytes = ""
        var fin = false
        self.iterateMutableFrames { frame -> FrameArray.FrameIterationResult in
            if let span = frame.span {
                span.withUnsafeBufferPointer { bytes += String(decoding: $0, as: UTF8.self) }
            }
            fin = frame.connectionComplete
            frame.finalize(success: true)
            return .removeFrameAndContinue
        }
        return (bytes, fin)
    }
}

@available(anyAppleOS 27, *)
extension RawSpan {
    fileprivate var utf8String: String {
        self.withUnsafeBytes { String(decoding: $0, as: UTF8.self) }
    }
}

@Suite
struct QUICStreamCoreTests {
    @Test
    @available(anyAppleOS 27, *)
    func partialReadResumesAtOffset() {
        var core = QUICStreamCore(id: nil)
        core.hold(["abcdef"])

        var seen = [String]()
        let outcome = core.read(minContiguous: 1) { span in
            seen.append(span.utf8String)
            return 2  // consume 2 bytes
        }

        #expect(outcome == .read(6))
        #expect(seen == ["abcdef", "cdef", "ef"])

        core.close(error: nil)
    }

    @Test
    @available(anyAppleOS 27, *)
    func declinedBytesAreHeldForTheNextRead() {
        var core = QUICStreamCore(id: nil)
        core.hold(["ab", "cd", "ef"])

        var seen = [String]()
        var calls = 0

        let first = core.read(minContiguous: 1) { span in
            seen.append(span.utf8String)
            calls += 1
            return calls == 1 ? 1 : 0
        }

        #expect(first == .read(1))

        let second = core.read(minContiguous: 1) { span in
            seen.append(span.utf8String)
            return span.byteCount
        }

        #expect(second == .read(5))
        #expect(seen == ["ab", "b", "b", "cd", "ef"])

        let nothingHeld = core.holdsNothing
        #expect(nothingHeld)

        core.close(error: nil)
    }

    @Test
    @available(anyAppleOS 27, *)
    func coalescesAcrossFrames() {
        var core = QUICStreamCore(id: nil)
        core.hold(["ab", "cd", "ef"])

        var seen = [String]()
        let first = core.read(minContiguous: 4) { span in
            seen.append(span.utf8String)
            return 3
        }

        #expect(first == .read(3))

        let needsAnotherVisit = core.needsReadVisit
        #expect(needsAnotherVisit)

        let second = core.read(minContiguous: 1) { span in
            seen.append(span.utf8String)
            return span.byteCount
        }

        #expect(second == .read(3))
        #expect(seen == ["abcd", "d", "ef"])

        core.close(error: nil)
    }

    @Test
    @available(anyAppleOS 27, *)
    func readWithNothingHeld() {
        var core = QUICStreamCore(id: nil)

        let outcome = core.read(minContiguous: 1) { _ in
            Issue.record("read a stream with nothing held")
            return 0
        }

        #expect(outcome == .nothingAvailable)

        core.close(error: nil)
    }

    @Test
    @available(anyAppleOS 27, *)
    func closeFinalizesHeldFrames() {
        var core = QUICStreamCore(id: nil)
        core.hold(["ab", "cd"])
        core.close(error: nil)

        let nothingHeld = core.holdsNothing
        #expect(nothingHeld)
    }

    @Test(arguments: [true, false])
    @available(anyAppleOS 27, *)
    func flushOnStreamWIthoutIDIsRefused(fin: Bool) {
        var core = QUICStreamCore(id: nil)
        core.write(ByteBuffer(string: "hello"))
        core.expectFlushRefused(fin: fin)

        let stillQueued = core._forTesting_hasPendingWrites
        #expect(stillQueued)

        core.close(error: nil)
    }

    @Test
    @available(anyAppleOS 27, *)
    func readPullsFromTheStackAndHoldsWhatIsLeft() {
        var core = QUICStreamCore.connected()
        var pulls = 0
        var calls = 0

        let outcome = core.read(
            minContiguous: 1,
            pull: {
                pulls += 1
                var frames = FrameArray()
                if pulls == 1 {
                    frames.add(frame: Frame(copyBuffer: Array("abcdef".utf8)))
                }
                return frames
            },
            { _ in
                // Takes 4 of the 6 bytes, then nothing more.
                calls += 1
                return calls == 1 ? 4 : 0
            }
        )

        // Pulled once for the bytes, and not again: the consumer left some of them.
        #expect(pulls == 1)
        #expect(outcome == .read(4))
        let needsAnotherVisit = core.needsReadVisit
        #expect(needsAnotherVisit)

        core.close(error: nil)
    }

    @Test(arguments: [true, false])
    @available(anyAppleOS 27, *)
    func flushHandsBackTheQueuedWrites(fin: Bool) throws {
        var core = QUICStreamCore.connected()
        core.write(ByteBuffer(string: "hel"))
        core.write(ByteBuffer(string: "lo"))

        switch try core.flush(fin: fin) {
        case .some(var outgoing):
            let contents = outgoing.takeContents()
            #expect(contents.bytes == "hello")
            #expect(contents.fin == fin)
        case .none:
            Issue.record("Expected the queued writes back")
        }

        let stillQueued = core._forTesting_hasPendingWrites
        #expect(!stillQueued)

        core.close(error: nil)
    }

    @Test
    @available(anyAppleOS 27, *)
    func flushWithNothingQueuedHandsBackNothingOrABareFin() throws {
        var core = QUICStreamCore.connected()

        switch try core.flush(fin: false) {
        case .some(var frames):
            frames.finalizeAllFramesAsFailed()
            Issue.record("Expected nothing to send")
        case .none:
            ()
        }

        switch try core.flush(fin: true) {
        case .some(var bareFin):
            let contents = bareFin.takeContents()
            #expect(contents.bytes == "")
            #expect(contents.fin)
        case .none:
            Issue.record("Expected a bare FIN")
        }

        core.close(error: nil)
    }

    @Test
    @available(anyAppleOS 27, *)
    func resetStreamAbortsTheSendSideOnce() {
        var core = QUICStreamCore.connected()
        core.write(ByteBuffer(string: "dropped"))

        let first = core.sendResetStream(code: QUICApplicationErrorCode(3)!)
        let second = core.sendResetStream(code: QUICApplicationErrorCode(3)!)

        #expect(first)
        #expect(!second)
        let stillQueued = core._forTesting_hasPendingWrites
        #expect(!stillQueued)

        core.close(error: nil)
    }

    @Test
    @available(anyAppleOS 27, *)
    func stopSendingAbortsTheReceiveSideOnce() {
        var core = QUICStreamCore.connected()
        core.hold(["dropped"])

        let first = core.sendStopSending(code: QUICApplicationErrorCode(3)!)
        let second = core.sendStopSending(code: QUICApplicationErrorCode(3)!)

        #expect(first)
        #expect(!second)
        let nothingHeld = core.holdsNothing
        #expect(nothingHeld)

        core.close(error: nil)
    }

    @Test
    @available(anyAppleOS 27, *)
    func peerStopSendingIsAnsweredWithAResetOnce() {
        var core = QUICStreamCore.connected()
        core.write(ByteBuffer(string: "dropped"))

        let first = core.receiveStopSending(code: QUICApplicationErrorCode(3)!)
        let second = core.receiveStopSending(code: QUICApplicationErrorCode(3)!)

        #expect(first)
        #expect(!second)
        let stillQueued = core._forTesting_hasPendingWrites
        #expect(!stillQueued)

        core.close(error: nil)
    }

    @Test
    @available(anyAppleOS 27, *)
    func resetIsNotSentOnAStreamWithoutAnID() {
        var core = QUICStreamCore(id: nil)

        let reset = core.sendResetStream(code: QUICApplicationErrorCode(3)!)
        let stopSending = core.sendStopSending(code: QUICApplicationErrorCode(3)!)

        #expect(!reset)
        #expect(!stopSending)

        core.close(error: nil)
    }
}

#endif  // DEBUG
