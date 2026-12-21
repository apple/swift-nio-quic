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

import NIOCore
import NIOQUICHelpers
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork

// MARK: - Events from the connection

/// The events of a `StandaloneQUICConnection`'s streams, which ``StandaloneQUICDriver`` hands to its
/// table by flow.
@available(anyAppleOS 27, *)
extension QUICStreamTable where Consumer: ~Copyable {
    /// The peer opened a stream. Its flow is connected and may hold data already.
    func standaloneInboundStream(flow: StandaloneFlowID, id: QUICStreamID) {
        let handle = self.insertSlot(id: id, state: nil)
        guard let transport = self._transportStates.pointer(for: handle) else {
            preconditionFailure("slot for \(handle) was recycled while it was made")
        }
        transport.pointee.standaloneFlow = flow
        self._byStandaloneFlow[flow] = handle
        self.assignID(id, to: handle)
        self._markReady(handle: handle, transport: transport, events: [.opened, .readable])
    }

    /// The connection assigned a stream the local peer opened its ID.
    func standaloneStreamConnected(flow: StandaloneFlowID, id: QUICStreamID?) {
        guard let handle = self._byStandaloneFlow[flow],
            let transport = self._transportStates.pointer(for: handle)
        else { return }
        // A stream the peer opened is created with its ID.
        if transport.pointee.core.id != nil {
            return
        }
        if let id {
            self.assignID(id, to: handle)
            self._markReady(handle: handle, transport: transport, events: .opened)
        }
    }

    /// The stream has something new for the consumer: data to read, or room to write.
    func standaloneStream(flow: StandaloneFlowID, events: QUICStreamEvents) {
        guard let handle = self._byStandaloneFlow[flow] else { return }
        self.markReady(handle: handle, events: events)
    }

    /// The peer sent RESET\_STREAM.
    func standalonePeerResetStream(flow: StandaloneFlowID, error: NetworkError?) {
        guard let handle = self._byStandaloneFlow[flow] else { return }
        switch Self.applicationErrorCode(error) {
        case .some(let code):
            self.peerResetStream(handle, code: code)
        case .none:
            ()
        }
    }

    /// The peer sent STOP\_SENDING, which the connection has already answered with RESET\_STREAM.
    func standalonePeerStoppedSending(flow: StandaloneFlowID, error: NetworkError?) {
        guard let handle = self._byStandaloneFlow[flow],
            let transport = self._transportStates.pointer(for: handle)
        else { return }
        switch Self.applicationErrorCode(error) {
        case .some(let code):
            // The connection answered for the stream, so the core's answer is not sent again.
            _ = transport.pointee.core.receiveStopSending(code: code)
            transport.pointee.stopSendingCode = code
            self._markReady(handle: handle, transport: transport, events: .stopSending)
        case .none:
            ()
        }
    }

    /// Both directions of the stream are done, or the connection closed.
    func standaloneStreamDisconnected(flow: StandaloneFlowID, error: NetworkError?) {
        guard let handle = self._byStandaloneFlow[flow] else { return }
        self.streamDisconnected(handle, error: error)
    }
}

// MARK: - Stream operations

/// The stream operations of a table on a `StandaloneQUICConnection`. They make the same decisions as
/// the `SwiftNetwork` ones, which ``QUICStreamCore`` takes; only the calls into the connection differ.
@available(anyAppleOS 27, *)
extension QUICStreamTable where Consumer: ~Copyable {
    /// Opens a stream. See ``open(_:state:)``.
    func standaloneOpen(
        _ type: QUICStreamType,
        state: consuming Consumer.StreamState,
        on driver: StandaloneQUICDriver<Consumer>
    ) throws -> QUICStreamHandle {
        let handle = self.insertSlot(id: nil, state: consume state)

        let flow: StandaloneFlowID
        do throws(NetworkError) {
            flow = try driver.openStream(unidirectional: type.isUnidirectional)
        } catch {
            self.vacateSlot(handle)
            throw QUICError.invalidStreamState
        }

        guard let transport = self._transportStates.pointer(for: handle) else {
            preconditionFailure("slot for \(handle) was recycled while its flow was opening")
        }
        transport.pointee.standaloneFlow = flow
        self._byStandaloneFlow[flow] = handle

        // Takes the `connected` event before returning when the peer's limits allow the stream now,
        // so that the stream has its ID, and can be flushed, right after `open`.
        driver.connectStream(flow)
        return handle
    }

    func standaloneRead(
        _ transport: UnsafeMutablePointer<QUICStreamTransportState>,
        minContiguous: Int,
        on driver: StandaloneQUICDriver<Consumer>,
        _ body: (_ span: borrowing RawSpan) -> Int
    ) -> QUICStreamReadOutcome {
        let flow = transport.pointee.standaloneFlow
        return transport.pointee.core.read(
            minContiguous: minContiguous,
            pull: {
                switch flow {
                case .some(let flow):
                    return driver.receiveStreamData(flow)
                case .none:
                    return FrameArray()
                }
            },
            body
        )
    }

    func standaloneWritableBytes(
        _ transport: UnsafeMutablePointer<QUICStreamTransportState>,
        on driver: StandaloneQUICDriver<Consumer>
    ) -> Int {
        // No room until the stream has its ID, as on the `SwiftNetwork` stack: writes are queued
        // until then.
        guard let flow = transport.pointee.standaloneFlow, transport.pointee.core.id != nil else {
            return 0
        }
        return driver.outboundRoomAvailable(flow)
    }

    func standaloneFlush(
        _ transport: UnsafeMutablePointer<QUICStreamTransportState>,
        fin: Bool,
        on driver: StandaloneQUICDriver<Consumer>
    ) throws {
        switch try transport.pointee.core.flush(fin: fin) {
        case .some(var outgoing):
            guard let flow = transport.pointee.standaloneFlow else {
                // The core refuses to flush a stream without an ID, and every stream with an ID
                // has a flow.
                outgoing.finalizeAllFramesAsFailed()
                throw QUICError.invalidStreamState
            }
            try driver.sendStreamData(outgoing, on: flow)
        case .none:
            ()
        }
    }

    func standaloneSendResetStream(
        _ transport: UnsafeMutablePointer<QUICStreamTransportState>,
        code: QUICApplicationErrorCode,
        on driver: StandaloneQUICDriver<Consumer>
    ) {
        if transport.pointee.core.sendResetStream(code: code), let flow = transport.pointee.standaloneFlow {
            driver.abortOutbound(flow, error: NetworkError(quicApplicationError: code.rawValue))
        }
    }

    func standaloneSendStopSending(
        _ transport: UnsafeMutablePointer<QUICStreamTransportState>,
        code: QUICApplicationErrorCode,
        on driver: StandaloneQUICDriver<Consumer>
    ) {
        if transport.pointee.core.sendStopSending(code: code), let flow = transport.pointee.standaloneFlow {
            driver.abortInbound(flow, error: NetworkError(quicApplicationError: code.rawValue))
        }
    }

    /// Closes a slot's stream and vacates the slot. See `_remove(handle:in:)`.
    func standaloneRemove(handle: QUICStreamHandle, on driver: StandaloneQUICDriver<Consumer>) {
        guard let transport = self._transportStates.pointer(for: handle) else { return }

        if let id = transport.pointee.core.id {
            let removed = self._byID.removeValue(forID: id)
            assert(removed == handle)
        }

        // First, so that no event finds the slot while the stream closes.
        let flow = transport.pointee.standaloneFlow
        if let flow {
            let removedFlow = self._byStandaloneFlow.removeValue(forKey: flow)
            assert(removedFlow == handle)
        }

        // Close in case it isn't already (close is idempotent).
        let error = transport.pointee.disconnectError
        transport.pointee.core.close(error: error)
        if let flow {
            driver.closeStream(flow, error: error)
        }

        self._transportStates.removeValue(for: handle)
        self._consumerStates.removeValue(at: handle.index)
    }

    /// Closes and vacates every remaining slot, without a visit. See `forceCloseAll(error:in:)`.
    func standaloneForceCloseAll(error: NetworkError?, on driver: StandaloneQUICDriver<Consumer>) {
        self.removeAllSlots { transport in
            transport.core.close(error: error)
            if let flow = transport.standaloneFlow {
                driver.closeStream(flow, error: error)
            }
        }
    }
}
