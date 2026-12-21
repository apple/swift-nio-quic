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

public import DequeModule
public import NIOQUICHelpers
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork

@available(anyAppleOS 27, *)
@usableFromInline
final class QUICStreamTable<Consumer: QUICStreamConsumer & ~Copyable> {
    /// The transport state for each stream.
    @usableFromInline
    var _transportStates: QUICStreamSlots<QUICStreamTransportState>

    /// The consumer's state for each stream.
    @usableFromInline
    var _consumerStates: QUICStreamConsumerStates<Consumer.StreamState>

    /// The streams which are ready to visit.
    ///
    /// Each stream appears at most once.
    @usableFromInline
    var _ready: Deque<QUICStreamHandle>

    /// The streams the consumer hasn't yet made state for.
    @usableFromInline
    var _needsState: Deque<QUICStreamHandle>

    /// Stream handles keyed by their ID.
    @usableFromInline
    var _byID: QUICStreamIDDictionary<QUICStreamHandle>

    /// Stream handles keyed by the identifier of the flow each stream is attached to.
    ///
    /// The stack delivers a stream's events `for` the flow that sent them, not for the identifier
    /// this table registered for the stream, so this is how the `ExternalInboundStreamLinkage`
    /// witnesses resolve an event back to its stream.
    var _byFlowIdentifier: [InstanceIdentifier: QUICStreamHandle]

    /// The identifier of whichever stream is currently being attached to the stack.
    ///
    /// `BaseInboundStreamLinkage.init(external:)` reads `identifier` exactly once, at
    /// construction, to seed its own immutable field — it is never consulted again after that.
    /// This is therefore only ever read immediately after being set, from directly within the
    /// same (single-threaded, per-connection) call that just registered it.
    ///
    /// Not `private`: the `identifier` witness that reads this lives in
    /// `QUICStreamTable+ExternalInboundStreamLinkage.swift`, a different file. Only the witness
    /// has to be `@usableFromInline`.
    var _pendingAttachIdentifier: InstanceIdentifier

    /// Store the lower linkage for a stream during calls to `open`.
    ///
    /// A `QUICStreamOpener`'s attach calls `ListenerLinkage.invokeAttachUpperProtocolToNewFlow`,
    /// which delivers the new stream's `BaseOutboundStreamLinkage` synchronously via a callback to
    /// this table's own `invokeAttachLowerProtocol`, fired from inside that same call. The callback
    /// stashes the linkage here once its attach has succeeded, and `open` takes it as soon as that
    /// call returns, so this is `nil` outside an `open`. `_pendingAttachIdentifier`, by contrast,
    /// keeps the identifier registered last.
    ///
    /// Not `private`, for the same reason as `_pendingAttachIdentifier` above: written from
    /// `invokeAttachLowerProtocol` in `QUICStreamTable+ExternalInboundStreamLinkage.swift`, a
    /// different file.
    var _pendingAttachLinkage: BaseOutboundStreamLinkage?

    /// Whether there is any pending output that needs to be drained by the connection.
    @usableFromInline
    var _outputPending: Bool

    /// Used for attaching locally opened streams to the `SwiftNetwork` stack. `nil` if
    /// the table isn't associated with a connection.
    var opener: QUICStreamOpener?

    /// Requests that the owning connection drains this table out of band.
    @usableFromInline
    var outOfBandDrain: (() -> Void)?

    /// Whether an out-of-band drain has been requested.
    @usableFromInline
    var outOfBandDrainRequested: Bool

    /// Whether the connection is in a read loop which is yet to drain the table.
    ///
    /// This is used to avoid unnecessary out-of-band drain calls.
    @usableFromInline
    var inReadLoop: Bool

    /// The role of the local peer.
    let role: Role

    /// The `SwiftNetwork` protocol stack the streams run on, when they do.
    struct SwiftNetworkBacking {
        /// Context for the `SwiftNetwork` stack.
        let context: NetworkContext

        /// The connection's queued callouts. The table's operations acquire the context through it.
        let callouts: QUICCallouts

        /// The instance the table's operations enter the stack as.
        ///
        /// Registered for the table's lifetime, and retired by ``retireAnchor()``, which must run
        /// before the table is released: the anchor's event manager traps on deinit otherwise.
        let anchor: EventContextAnchor
    }

    /// The `SwiftNetwork` protocol stack, or `nil` if the streams run on a `StandaloneQUICConnection`.
    private let swiftNetwork: SwiftNetworkBacking?

    /// The driver whose `StandaloneQUICConnection` the streams run on, or `nil` if they run on the
    /// `SwiftNetwork` protocol stack or the table has closed. ``retireAnchor()`` drops it, which
    /// breaks the cycle with the driver.
    var standalone: StandaloneQUICDriver<Consumer>?

    /// Whether a table on a `StandaloneQUICConnection` has closed.
    var standaloneClosed: Bool

    /// The streams of a table on a `StandaloneQUICConnection`, by the flow the connection's events
    /// name.
    var _byStandaloneFlow: [StandaloneFlowID: QUICStreamHandle]

    /// Context for the `SwiftNetwork` stack.
    ///
    /// - Precondition: The streams run on the `SwiftNetwork` protocol stack.
    var context: NetworkContext { self.swiftNetwork!.context }

    /// The connection's queued callouts. The table's operations acquire the context through it.
    ///
    /// - Precondition: The streams run on the `SwiftNetwork` protocol stack.
    var callouts: QUICCallouts { self.swiftNetwork!.callouts }

    /// The instance the table's operations enter the stack as.
    ///
    /// - Precondition: The streams run on the `SwiftNetwork` protocol stack.
    var anchor: EventContextAnchor { self.swiftNetwork!.anchor }

    /// Creates a table on the `SwiftNetwork` protocol stack. Must be called with no event context
    /// held: it registers the table's anchor.
    init(role: Role, context: NetworkContext, callouts: QUICCallouts) {
        self._transportStates = QUICStreamSlots()
        self._consumerStates = QUICStreamConsumerStates()
        self._ready = []
        self._needsState = []
        self._byID = QUICStreamIDDictionary()
        self._byFlowIdentifier = [:]
        self._pendingAttachIdentifier = InstanceIdentifier()
        self._pendingAttachLinkage = nil
        self._outputPending = false
        self.opener = nil
        self.inReadLoop = false
        self.outOfBandDrainRequested = false
        self.role = role
        self.swiftNetwork = SwiftNetworkBacking(
            context: context,
            callouts: callouts,
            anchor: EventContextAnchor(context: context)
        )
        self.standalone = nil
        self.standaloneClosed = false
        self._byStandaloneFlow = [:]
    }

    /// Creates a table whose streams run on `driver`'s `StandaloneQUICConnection`.
    init(role: Role, driver: StandaloneQUICDriver<Consumer>) {
        self._transportStates = QUICStreamSlots()
        self._consumerStates = QUICStreamConsumerStates()
        self._ready = []
        self._needsState = []
        self._byID = QUICStreamIDDictionary()
        self._byFlowIdentifier = [:]
        self._pendingAttachIdentifier = InstanceIdentifier()
        self._pendingAttachLinkage = nil
        self._outputPending = false
        self.opener = nil
        self.inReadLoop = false
        self.outOfBandDrainRequested = false
        self.role = role
        self.swiftNetwork = nil
        self.standalone = driver
        self.standaloneClosed = false
        self._byStandaloneFlow = [:]
    }

    deinit {
        precondition(
            self.isClosed,
            "QUICStreamTable released before closeAll(error:disconnect:into:) or retireAnchor()"
        )
        // Ensure all buffered data is cleaned up (i.e., finalize the frames).
        self.vacateAllSlots()
    }

    /// The number of streams in the table.
    @inlinable
    var count: Int {
        self._transportStates.count
    }

    /// Whether a drain would have anything to report.
    @inlinable
    var hasPendingWork: Bool {
        !self._ready.isEmpty
    }

    /// Whether the table has closed: its anchor is retired, and it takes no new streams.
    var isClosed: Bool {
        if let swiftNetwork = self.swiftNetwork {
            return swiftNetwork.anchor.identifier.isNone
        }
        return self.standaloneClosed
    }
}

// MARK: - Bookkeeping

@available(anyAppleOS 27, *)
extension QUICStreamTable where Consumer: ~Copyable {
    /// Marks the stream for the given handle as ready, enqueueing it if it isn't already enqueued.
    @inlinable
    func markReady(handle: QUICStreamHandle, events: QUICStreamEvents) {
        if let transport = self._transportStates.pointer(for: handle) {
            self._markReady(handle: handle, transport: transport, events: events)
        }  // else: handle was invalid; no-op.
    }

    @inlinable
    func _markReady(
        handle: QUICStreamHandle,
        transport: UnsafeMutablePointer<QUICStreamTransportState>,
        events: QUICStreamEvents
    ) {
        let hadNoEvents = transport.pointee.events.isEmpty
        transport.pointee.events.formUnion(events)

        if hadNoEvents && !events.isEmpty {
            self._ready.append(handle)

            if !self.inReadLoop && !self.outOfBandDrainRequested {
                self.outOfBandDrainRequested = true
                self.outOfBandDrain?()
            }
        }
    }

    /// Records that a stream handed something to the stack which has to be flushed.
    @inlinable
    func markOutputPending() {
        self._outputPending = true
    }

    /// Returns whether there is output pending, and clears the pending output state.
    func clearOutputPending() -> Bool {
        let hadOutputPending = self._outputPending
        self._outputPending = false
        return hadOutputPending
    }

    /// Adds a slot for a stream, with the consumer's state for it.
    ///
    /// - Parameters:
    ///   - id: The stream ID, if the stack has already assigned one.
    ///   - state: The consumer's state for the stream. Streams which don't provide state here
    ///     will make state via ``QUICStreamConsumer/makeStreamState(_:)`` before their first visit.
    @inlinable
    func insertSlot(
        id: QUICStreamID?,
        state: consuming Consumer.StreamState?
    ) -> QUICStreamHandle {
        let transportState = QUICStreamTransportState(core: QUICStreamCore(id: id))
        let handle = self._transportStates.insert(transportState)
        let consumerStatePointer = self._consumerStates.reserve(at: handle.index)

        if let state {
            consumerStatePointer.pointee = consume state
            self._transportStates.withValue(for: handle) { $0.hasState = true }
        } else {
            self._needsState.append(handle)
        }

        if let id {
            self._byID[id] = handle
        }  // else local peer opened the stream, id is assigned later.

        return handle
    }

    /// Registers a fresh identifier for `handle`'s stream, using that stream's own event
    /// manager. Also stashes it as the identifier `ExternalInboundStreamLinkage.identifier` will
    /// report on the very next `BaseInboundStreamLinkage(external: self)` construction — call
    /// this immediately before that construction, not before.
    func registerIdentifier(
        for handle: QUICStreamHandle,
        in eventContext: inout NetworkContext.EventContext
    ) -> InstanceIdentifier {
        guard let transport = self._transportStates.pointer(for: handle) else {
            preconditionFailure("slot for \(handle) was recycled before it could be registered")
        }
        let identifier = InstanceIdentifier(eventManager: &transport.pointee.eventManager, in: &eventContext)
        self._pendingAttachIdentifier = identifier
        return identifier
    }

    /// As ``registerIdentifier(for:in:)``, for use with no event context held: registering then
    /// acquires the context itself.
    func registerIdentifier(for handle: QUICStreamHandle) -> InstanceIdentifier {
        guard let transport = self._transportStates.pointer(for: handle) else {
            preconditionFailure("slot for \(handle) was recycled before it could be registered")
        }
        let identifier = InstanceIdentifier(context: self.context, eventManager: &transport.pointee.eventManager)
        self._pendingAttachIdentifier = identifier
        return identifier
    }

    /// Attaches `handle`'s stream to the flow `linkage` leads to, and indexes the stream by that
    /// flow's identifier, which is what the stack's events for the stream arrive `for`.
    ///
    /// Call before connecting the stream: connecting hands over the events the flow buffered.
    func attach(_ handle: QUICStreamHandle, identifier: InstanceIdentifier, linkage: BaseOutboundStreamLinkage) {
        guard let transport = self._transportStates.pointer(for: handle) else {
            preconditionFailure("slot for \(handle) was recycled while its flow was attaching")
        }
        transport.pointee.swiftNetworkStream.attach(linkage: linkage, identifier: identifier)
        transport.pointee.flowIdentifier = linkage.identifier
        assert(self._byFlowIdentifier[linkage.identifier] == nil)  // A flow attaches to at most one stream.
        self._byFlowIdentifier[linkage.identifier] = handle
    }

    /// Records the ID the stack assigned, indexes it, and connects the stream's state machine.
    @usableFromInline
    func assignID(_ id: QUICStreamID, to handle: QUICStreamHandle) {
        guard let pointer = self._transportStates.pointer(for: handle) else { return }

        switch pointer.pointee.core.connected(id: id, direction: self.direction(of: id)) {
        case .activateStream:
            ()
        case .ignoreAlreadyConnected:
            ()  // A second connected event for the same stream; the ID cannot have changed.
        case .ignoreAlreadyClosed:
            ()  // Closed while the event was in flight.
        }

        self._byID.updateValue(handle, forID: id)
    }

    /// The handle for a stream ID, or `nil` if no live stream has it.
    @usableFromInline
    func handle(forID id: QUICStreamID) -> QUICStreamHandle? {
        if let handle = self._byID[id], self._transportStates.containsValue(for: handle) {
            return handle
        } else {
            return nil
        }
    }

    /// Runs `body` on a stream and the consumer's state for it.
    ///
    /// > Important: You **MUST NOT** call `withStream` re-entrantly for the same handle. Doing so
    /// > will result in a runtime trap.
    ///
    /// - Parameters:
    ///   - handle: The handle for the stream to access.
    ///   - body: Called with the stream and state for the stream aliased by the given handle.
    ///     Called at most once. The closure won't be called if the handle doesn't alias an open
    ///     stream.
    /// - Returns: the result of `body`, or `nil` if the stream wasn't open.
    @inlinable
    func withStream<Result: ~Copyable, Failure: Error>(
        handle: QUICStreamHandle,
        execute body: (
            _ stream: inout QUICStream<Consumer>,
            _ state: inout Consumer.StreamState
        ) throws(Failure) -> Result
    ) throws(Failure) -> Result? {
        guard let pointer = self._transportStates.pointer(for: handle) else { return nil }
        guard pointer.pointee.hasState else { return nil }

        // The slot is "borrowed" for the duration of this call. Attempting to re-entrantly call
        // `withStream` will trap here. Doing this would be very surprising user behavior (they
        // are already accessing the stream in the same lexical scope) and potentially unsafe as
        // both streams would be accessing the same underlying memory for the transport and consumer
        // state.
        pointer.pointee.beginBorrow()
        defer { pointer.pointee.endBorrow() }

        let consumerState = self._consumerStates.pointer(at: handle.index)
        var stream = QUICStream<Consumer>(table: self, transport: pointer, handle: handle)
        return try body(&stream, &consumerState.pointee!)  // checked above
    }

    /// The direction of a stream from its ID and this endpoint's role.
    private func direction(of id: QUICStreamID) -> QUICStreamDirection {
        switch id.type {
        case .clientInitiatedBidirectional, .serverInitiatedBidirectional:
            return .bidirectional
        case .clientInitiatedUnidirectional:
            return self.role == .client ? .sendOnly : .receiveOnly
        case .serverInitiatedUnidirectional:
            return self.role == .server ? .sendOnly : .receiveOnly
        }
    }
}

// MARK: - Stack events

@available(anyAppleOS 27, *)
extension QUICStreamTable where Consumer: ~Copyable {
    /// The stack assigned the stream its ID.
    func streamConnected(_ handle: QUICStreamHandle, in eventContext: inout NetworkContext.EventContext) {
        guard let transport = self._transportStates.pointer(for: handle) else { return }

        // Inbound streams have the stream core created with an ID; only consult metadata if the ID
        // isn't already set.
        let id: QUICStreamID?
        if let known = transport.pointee.core.id {
            id = known
        } else if let rawID = self.metadata(of: transport, in: &eventContext)?.streamID {
            id = QUICStreamID(rawValue: rawID)
        } else {
            id = nil
        }

        if let id {
            self.assignID(id, to: handle)
            self._markReady(handle: handle, transport: transport, events: .opened)
        }
    }

    /// The stream disconnected.
    func streamDisconnected(_ handle: QUICStreamHandle, error: NetworkError?) {
        guard let transport = self._transportStates.pointer(for: handle) else { return }

        transport.pointee.closeError = error
        transport.pointee.disconnectError = error

        // `.readable` as well: there may be leftover data and this will be the last chance to
        // get it.
        self._markReady(handle: handle, transport: transport, events: [.closed, .readable])
    }

    /// The peer sent RESET\_STREAM.
    func peerResetStream(_ handle: QUICStreamHandle, code: QUICApplicationErrorCode) {
        guard let transport = self._transportStates.pointer(for: handle) else { return }

        transport.pointee.core.receiveResetStream(code: code)
        transport.pointee.resetCode = code

        self._markReady(handle: handle, transport: transport, events: .reset)
    }

    /// The peer sent STOP\_SENDING.
    func peerStoppedSending(
        _ handle: QUICStreamHandle,
        code: QUICApplicationErrorCode,
        in eventContext: inout NetworkContext.EventContext
    ) {
        guard let transport = self._transportStates.pointer(for: handle) else { return }

        if transport.pointee.core.receiveStopSending(code: code) {
            self.abortOutbound(of: transport, error: NetworkError(quicApplicationError: code.rawValue), in: &eventContext)
        }
        transport.pointee.stopSendingCode = code

        self._markReady(handle: handle, transport: transport, events: .stopSending)
    }
}

// MARK: - Draining

@available(anyAppleOS 27, *)
extension QUICStreamTable where Consumer: ~Copyable {
    /// Hand each ready stream to the consumer.
    ///
    /// Holds no event context while the consumer runs: its stream operations each acquire one.
    func drain(into consumer: inout Consumer) {
        self.outOfBandDrainRequested = false

        while let handle = self._needsState.popFirst() {
            guard let transport = self._transportStates.pointer(for: handle) else { continue }
            assert(!transport.pointee.hasState)

            var stream = QUICStream<Consumer>(table: self, transport: transport, handle: handle)
            let consumerState = self._consumerStates.pointer(at: handle.index)
            consumerState.pointee = consumer.makeStreamState(&stream)
            transport.pointee.hasState = true
        }

        var iterator = QUICStreamIterator(table: self)
        consumer.processStreams(&iterator)
        // Finish any visit the consumer didn't pull to completion, so `QUICStreamIterator.deinit`'s
        // precondition holds once the iterator's scope ends right after this.
        iterator._finishVisit()

        // A read loop drains the table once, so if this drain was it, a stream marked ready from
        // now on (say, from `channelReadComplete` or the read loop's final flush) needs a drain of
        // its own.
        self.inReadLoop = false
    }

    /// Marks every stream as closed and visits each of them, then retires the table's anchor.
    ///
    /// The table's operations can't be used afterwards.
    ///
    /// - Parameters:
    ///   - error: Reported to the consumer as the reason each stream closed.
    ///   - disconnect: Sent to the stack, and through it the peer. Separate from `error` because a
    ///     connection-level failure is not always a `NetworkError`, and narrowing to one would lose
    ///     the more useful of the two on the consumer's side.
    ///   - consumer: The consumer to drain into.
    func closeAll(
        error: (any Error)?,
        disconnect: NetworkError?,
        into consumer: inout Consumer
    ) {
        var index = QUICStreamHandle.Index.first
        while index.rawValue < self._transportStates.allocated {
            let transport = self._transportStates.pointer(at: index)
            let handle = self._transportStates.handle(at: index)

            if let transport, let handle {
                transport.pointee.closeError = error
                transport.pointee.disconnectError = disconnect
                // `.readable` too: this is the last chance for the consumer to pull any data.
                self._markReady(handle: handle, transport: transport, events: [.closed, .readable])
            }

            index.advance()
        }

        self.drain(into: &consumer)
        if let driver = self.standalone {
            self.standaloneForceCloseAll(error: disconnect, on: driver)
        } else if self.swiftNetwork != nil {
            self.withEventContext { eventContext in
                self.forceCloseAll(error: disconnect, in: &eventContext)
            }
        }
        self.retireAnchor()
        // Closed first, and with nothing held: the states' deinits are consumer code, and an `open`
        // from one now throws.
        self._consumerStates.removeAll()
    }

    /// Removes and returns the next stream from the ready queue.
    @inlinable
    func nextReadyHandle() -> QUICStreamHandle? {
        self._ready.popFirst()
    }

    @usableFromInline
    struct ReadySlot {
        @usableFromInline
        var transport: UnsafeMutablePointer<QUICStreamTransportState>
        @usableFromInline
        var state: UnsafeMutablePointer<Consumer.StreamState?>
        @usableFromInline
        var events: QUICStreamEvents

        @inlinable
        init(
            transport: UnsafeMutablePointer<QUICStreamTransportState>,
            state: UnsafeMutablePointer<Consumer.StreamState?>,
            events: QUICStreamEvents
        ) {
            self.transport = transport
            self.state = state
            self.events = events
        }
    }

    /// Returns the ``ReadySlot` for a handle, or `nil` if the handle is invalid.
    ///
    /// This is used only by ``QUICStreamIterator`` immediately prior to visiting the stream.
    @inlinable
    func readySlot(
        for handle: QUICStreamHandle
    ) -> ReadySlot? {
        guard let transport = self._transportStates.pointer(for: handle) else {
            // Possible if the stream gets closed by SwiftNetwork before the first visit.
            return nil
        }

        // Streams only get added to the ready queue when they have events.
        precondition(!transport.pointee.events.isEmpty)
        // State is created for streams before creating the iterator (which is the only caller of
        // this function).
        precondition(transport.pointee.hasState)

        return ReadySlot(
            transport: transport,
            state: self._consumerStates.pointer(at: handle.index),
            events: transport.pointee.events
        )
    }

    /// Clears the flags a visit presented and, if that visit was the stream's last, recycles its
    /// slot.
    ///
    /// Acquires the event context only to recycle the slot.
    @usableFromInline
    func finishVisit(_ handle: QUICStreamHandle, presented: QUICStreamEvents) {
        if presented.contains(.closed) {
            self.vacateSlot(handle)
        } else if let transport = self._transportStates.pointer(for: handle) {
            // Clear the events which were shown in the last visit.
            transport.pointee.events.subtract(presented)

            // Visit didn't consume all bytes: it should be readable in the next visit.
            if transport.pointee.core.needsReadVisit {
                transport.pointee.events.insert(.readable)
            }

            if !transport.pointee.events.isEmpty {
                self._ready.append(handle)
            }
        }
    }
}

// MARK: - Slot teardown

@available(anyAppleOS 27, *)
extension QUICStreamTable where Consumer: ~Copyable {
    /// Closes and vacates a slot, without a visit.
    ///
    /// - Precondition: The slot has no consumer state. `_remove` would release it with the event
    ///   context held, and its deinit is consumer code: use ``vacateSlot(_:)`` for such a slot.
    func vacateSlot(_ handle: QUICStreamHandle, in eventContext: inout NetworkContext.EventContext) {
        assert(
            self._transportStates.pointer(for: handle)?.pointee.hasState != true,
            "A slot with consumer state must be vacated with nothing held"
        )
        // Note: this is helpful for a stream which never reached the stack, the consumer wasn't
        // told about it so there's nothing to report.
        self._remove(handle: handle, in: &eventContext)
    }

    /// As ``vacateSlot(_:in:)``, but acquires the event context itself, and releases the consumer's
    /// state for the stream only once that acquisition has ended.
    func vacateSlot(_ handle: QUICStreamHandle) {
        let state = self.takeConsumerState(for: handle)
        if let driver = self.standalone {
            self.standaloneRemove(handle: handle, on: driver)
        } else {
            self.withEventContext { eventContext in
                self._remove(handle: handle, in: &eventContext)
            }
        }
        // Only now, with nothing held: the state's deinit is consumer code.
        _ = consume state
    }

    /// Moves the consumer's state for `handle`'s stream out of the table, for the caller to release
    /// once no event context is held.
    private func takeConsumerState(for handle: QUICStreamHandle) -> Consumer.StreamState? {
        if self._transportStates.pointer(for: handle) == nil {
            return nil
        }
        return self._consumerStates.pointer(at: handle.index).pointee.take()
    }

    /// Closes a slot's stream core and vacates the slot.
    ///
    /// - Parameter handle: The handle the visit was made with.
    private func _remove(handle: QUICStreamHandle, in eventContext: inout NetworkContext.EventContext) {
        guard let transport = self._transportStates.pointer(for: handle) else { return }

        if let id = transport.pointee.core.id {
            let removed = self._byID.removeValue(forID: id)
            assert(removed == handle)
        }

        let removedFlow = self._byFlowIdentifier.removeValue(forKey: transport.pointee.flowIdentifier)
        assert(removedFlow == nil || removedFlow == handle)  // nil: the slot never attached.

        // Close in case it isn't already (close is idempotent).
        let error = transport.pointee.disconnectError
        transport.pointee.core.close(error: error)
        Self.disconnectAndDetach(&transport.pointee.swiftNetworkStream, error: error, in: &eventContext)
        self.unregisterEventManager(of: &transport.pointee, in: &eventContext)

        self._transportStates.removeValue(for: handle)
        self._consumerStates.removeValue(at: handle.index)
    }

    /// Retires the stack's registration of a slot's event manager, which traps on deinit otherwise.
    /// A no-op for a slot that never registered.
    ///
    /// Only a `ProtocolInstance` can unregister an event manager, and a slot isn't one, so the
    /// manager moves into a `SlotRegistration` to be unregistered.
    private func unregisterEventManager(
        of transport: inout QUICStreamTransportState,
        in eventContext: inout NetworkContext.EventContext
    ) {
        var registration = SlotRegistration(
            context: self.context,
            identifier: InstanceIdentifier(),
            eventManager: exchange(&transport.eventManager, with: ProtocolEventManager())
        )
        registration.unregisterEventManager(in: &eventContext)
    }

    /// Vacates every remaining slot, running `perSlot` on each slot just before it's dropped.
    /// Shared by `forceCloseAll(error:in:)` (detaches from the stack) and `vacateAllSlots()`
    /// (doesn't) so a future field added to one of these bulk-teardown paths isn't forgotten in
    /// the other. Consumer states are the caller's to release.
    func removeAllSlots(perSlot: (inout QUICStreamTransportState) -> Void) {
        // First, so no event resolves a stream while `removeAll` has the slots: closing a stream
        // can deliver its events synchronously.
        self._byFlowIdentifier.removeAll()
        self._byStandaloneFlow.removeAll()
        self._transportStates.removeAll { transport in
            var transport = consume transport
            perSlot(&transport)
        }
        self._ready.removeAll(keepingCapacity: true)
        self._needsState.removeAll(keepingCapacity: true)
        self._byID.removeAll()
    }

    /// Closes and vacates every remaining slot, without a visit.
    private func forceCloseAll(error: NetworkError?, in eventContext: inout NetworkContext.EventContext) {
        self.removeAllSlots { transport in
            transport.core.close(error: error)
            Self.disconnectAndDetach(&transport.swiftNetworkStream, error: error, in: &eventContext)
            self.unregisterEventManager(of: &transport, in: &eventContext)
        }
    }

    /// Vacates every remaining slot without touching the stack.
    ///
    /// Used only from `deinit`, which has no event context, so unlike `forceCloseAll(error:in:)`
    /// this doesn't disconnect the streams from the stack. Only slots that never reached the stack are
    /// expected by then: a stream still attached means `closeAll` never ran, and its registered
    /// event manager traps.
    private func vacateAllSlots() {
        self.removeAllSlots { transport in
            transport.core.discardBufferedReadsAndWrites()
        }
    }
}

// MARK: - Event context

@available(anyAppleOS 27, *)
extension QUICStreamTable where Consumer: ~Copyable {
    /// Runs `body` with the connection's event context, entering the stack as the table's anchor.
    ///
    /// The anchor is never a callee. The operations here call QUIC stream flows, whose parent, the
    /// `QUICConnection`, is idle wherever consumer code runs.
    func withEventContext<R, E: Error>(
        _ body: (inout NetworkContext.EventContext) throws(E) -> R
    ) throws(E) -> R {
        precondition(!self.isClosed, "stream table used after it was closed")
        return try self.callouts.enter(as: self.anchor, body)
    }

    /// Retires the table's anchor, after which its operations can't acquire the event context.
    /// Idempotent.
    func retireAnchor() {
        if let swiftNetwork = self.swiftNetwork {
            swiftNetwork.anchor.retire(through: swiftNetwork.callouts)
        } else {
            self.standaloneClosed = true
            // Breaks the cycle with the driver.
            self.standalone = nil
        }
    }
}

// MARK: - Stream operations

/// `QUICStream`'s operations that reach the stack. Each acquires the event context only while it
/// needs the stack: `read` for each pull from it, the others for the whole call.
@available(anyAppleOS 27, *)
extension QUICStreamTable where Consumer: ~Copyable {
    /// Reads from the stream `transport` belongs to.
    ///
    /// Acquires the event context only for each pull from the stack, so `body` runs with nothing
    /// held.
    @usableFromInline
    func read(
        _ transport: UnsafeMutablePointer<QUICStreamTransportState>,
        minContiguous: Int,
        _ body: (_ span: borrowing RawSpan) -> Int
    ) -> QUICStreamReadOutcome {
        if let driver = self.standalone {
            return self.standaloneRead(transport, minContiguous: minContiguous, on: driver, body)
        }
        return transport.pointee.core.read(
            minContiguous: minContiguous,
            pull: {
                var pulled = FrameArray()
                self.withEventContext { eventContext in
                    pulled = self.receiveStreamData(of: transport, in: &eventContext)
                }
                return pulled
            },
            body
        )
    }

    /// How many bytes the stream `transport` belongs to will accept right now, which is advisory: a
    /// write past it is buffered rather than refused.
    ///
    /// Note that this returns `0` until the stack has assigned the stream its ID, which is not the
    /// same as no room: writes may be queued before then, but flushing them is refused until the ID
    /// arrives.
    @usableFromInline
    func writableBytes(_ transport: UnsafeMutablePointer<QUICStreamTransportState>) -> Int {
        if let driver = self.standalone {
            return self.standaloneWritableBytes(transport, on: driver)
        }
        return self.withEventContext { eventContext in
            self.outboundRoomAvailable(of: transport, in: &eventContext)
        }
    }

    /// Writes the queued data of the stream `transport` belongs to.
    @usableFromInline
    func flush(_ transport: UnsafeMutablePointer<QUICStreamTransportState>, fin: Bool) throws {
        if let driver = self.standalone {
            try self.standaloneFlush(transport, fin: fin, on: driver)
            return
        }
        try self.withEventContext { eventContext in
            switch try transport.pointee.core.flush(fin: fin) {
            case .some(let outgoing):
                try self.sendStreamData(outgoing, of: transport, in: &eventContext)
            case .none:
                ()
            }
        }
    }

    /// Resets the send side of the stream `transport` belongs to.
    @usableFromInline
    func sendResetStream(_ transport: UnsafeMutablePointer<QUICStreamTransportState>, code: QUICApplicationErrorCode) {
        if let driver = self.standalone {
            self.standaloneSendResetStream(transport, code: code, on: driver)
            return
        }
        self.withEventContext { eventContext in
            if transport.pointee.core.sendResetStream(code: code) {
                self.abortOutbound(
                    of: transport,
                    error: NetworkError(quicApplicationError: code.rawValue),
                    in: &eventContext
                )
            }
        }
    }

    /// Closes the receive side of the stream `transport` belongs to.
    @usableFromInline
    func sendStopSending(_ transport: UnsafeMutablePointer<QUICStreamTransportState>, code: QUICApplicationErrorCode) {
        if let driver = self.standalone {
            self.standaloneSendStopSending(transport, code: code, on: driver)
            return
        }
        self.withEventContext { eventContext in
            if transport.pointee.core.sendStopSending(code: code) {
                self.abortInbound(
                    of: transport,
                    error: NetworkError(quicApplicationError: code.rawValue),
                    in: &eventContext
                )
            }
        }
    }
}

// MARK: - SwiftNetwork stream calls

/// The calls into `SwiftNetwork` for a slot's stream.
///
/// Each takes the action from the stream's `SwiftNetworkStreamHandle` first, which ends the access to
/// the handle, and only then calls the linkage: the call can deliver the stream's events
/// synchronously, which re-enter the table. See `SwiftNetworkStreamHandle`.
@available(anyAppleOS 27, *)
extension QUICStreamTable where Consumer: ~Copyable {
    /// The stack's metadata for the stream, or `nil` if it isn't attached.
    private func metadata(
        of transport: UnsafeMutablePointer<QUICStreamTransportState>,
        in eventContext: inout NetworkContext.EventContext
    ) -> ProtocolMetadata<QUICProtocol>? {
        switch transport.pointee.swiftNetworkStream.invokeGetMetadata() {
        case .proceed(let linkage, let identifier):
            return linkage.invokeGetMetadata(for: identifier, in: &eventContext) as ProtocolMetadata<QUICProtocol>?
        case .ignore:
            return nil
        }
    }

    /// Takes whatever the stack holds for the stream, or nothing.
    private func receiveStreamData(
        of transport: UnsafeMutablePointer<QUICStreamTransportState>,
        in eventContext: inout NetworkContext.EventContext
    ) -> FrameArray {
        let received: FrameArray?

        switch transport.pointee.swiftNetworkStream.invokeReceiveStreamData() {
        case .proceed(let linkage, let identifier):
            do throws(NetworkError) {
                received = try linkage.invokeReceiveStreamData(
                    minimumBytes: 1,
                    maximumBytes: .max,
                    for: identifier,
                    in: &eventContext
                )
            } catch {
                // Nothing readable: the stack reports what went wrong as a disconnect event
                // rather than through this call.
                received = nil
            }

        case .handleViolation:
            received = nil  // Not attached: the stack has nothing (more) for this stream.
        }

        switch consume received {
        case .some(let frames):
            return frames
        case .none:
            return FrameArray()
        }
    }

    /// How many bytes the stack takes for the stream right now.
    private func outboundRoomAvailable(
        of transport: UnsafeMutablePointer<QUICStreamTransportState>,
        in eventContext: inout NetworkContext.EventContext
    ) -> Int {
        switch transport.pointee.swiftNetworkStream.invokeSendStreamData() {
        case .proceed(let linkage, let identifier):
            do throws(NetworkError) {
                return try linkage.invokeGetOutboundStreamDataRoomAvailable(for: identifier, in: &eventContext)
            } catch {
                return 0  // Not connected, or the stack has finished with the send side.
            }

        case .handleViolation:
            return 0
        }
    }

    /// Hands `frames` to the stack for the stream.
    ///
    /// - Throws: If the stack rejected them, or if the stream isn't attached, in which case the
    ///   frames are finalized as failed.
    private func sendStreamData(
        _ frames: consuming FrameArray,
        of transport: UnsafeMutablePointer<QUICStreamTransportState>,
        in eventContext: inout NetworkContext.EventContext
    ) throws {
        switch transport.pointee.swiftNetworkStream.invokeSendStreamData() {
        case .proceed(let linkage, let identifier):
            try linkage.invokeSendStreamData(frames, from: identifier, in: &eventContext)

        case .handleViolation(let reason):
            frames.finalizeAllFramesAsFailed()
            throw SwiftNetworkStreamHandle.violationError(operation: "invokeSendStreamData", reason: reason)
        }
    }

    /// Aborts the stream's receive side on the stack, which sends STOP\_SENDING.
    private func abortInbound(
        of transport: UnsafeMutablePointer<QUICStreamTransportState>,
        error: NetworkError?,
        in eventContext: inout NetworkContext.EventContext
    ) {
        switch transport.pointee.swiftNetworkStream.invokeAbortInbound() {
        case .proceed(let linkage, let identifier):
            do throws(NetworkError) {
                try linkage.invokeAbortInbound(error: error, for: identifier, in: &eventContext)
            } catch {
                ()  // The stack has already torn the receive side down.
            }
        case .ignore:
            ()  // Not attached: there is nothing to abort.
        }
    }

    /// Aborts the stream's send side on the stack, which sends RESET\_STREAM.
    private func abortOutbound(
        of transport: UnsafeMutablePointer<QUICStreamTransportState>,
        error: NetworkError?,
        in eventContext: inout NetworkContext.EventContext
    ) {
        switch transport.pointee.swiftNetworkStream.invokeAbortOutbound() {
        case .proceed(let linkage, let identifier):
            do throws(NetworkError) {
                try linkage.invokeAbortOutbound(error: error, for: identifier, in: &eventContext)
            } catch {
                ()  // The stack has already torn the send side down.
            }
        case .ignore:
            ()  // Not attached: there is nothing to abort.
        }
    }

    /// Disconnects the stream from the stack and detaches it.
    ///
    /// Only for a stream no event can reach any more: its slot is out of the table's indexes.
    ///
    /// - Parameter error: The error to disconnect with, or `nil` for a clean close.
    private static func disconnectAndDetach(
        _ stream: inout SwiftNetworkStreamHandle,
        error: NetworkError?,
        in eventContext: inout NetworkContext.EventContext
    ) {
        switch stream.invokeDisconnect() {
        case .proceed(let linkage, let identifier):
            linkage.invokeDisconnect(error: error, for: identifier, in: &eventContext)
        case .ignore:
            ()  // Never attached, or already detached.
        }

        switch stream.invokeDetach() {
        case .proceed(let linkage, let identifier):
            do throws(NetworkError) {
                try linkage.invokeDetach(for: identifier, in: &eventContext)
            } catch {
                ()  // The stack has already let go of its side.
            }
        case .skipNotAttached:
            ()  // The stream never reached the stack: its attach failed.
        case .skipAlreadyDetached:
            ()
        }
    }
}

/// A slot's event manager, moved out of the slot to be unregistered: see
/// `QUICStreamTable.unregisterEventManager(of:in:)`.
@available(anyAppleOS 27, *)
private struct SlotRegistration: ProtocolInstance, ~Copyable {
    let context: NetworkContext
    var identifier: InstanceIdentifier
    var eventManager: ProtocolEventManager
}
