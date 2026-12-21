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

import Logging
import NIOCore
import NIOQUICHelpers
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork
@_spi(SwiftTLSOptions) @_spi(SwiftTLSProtocol) import SwiftTLS
import Synchronization

/// A QUIC connection driven through SwiftNetwork's `StandaloneQUICConnection`.
///
/// The connection is a value this driver owns. Nothing else schedules for it: the driver hands it
/// datagrams and the time, runs what it asks for (`turn`), takes its events and its output, and arms
/// one timer for the deadline it wants. Streams run on the connection's stream table, whose
/// standalone backend calls into the driver.
///
/// Every call into the connection is followed by ``afterCall()``. Taking the connection's events only
/// updates NIOQUIC's state, the stream table's and the channel's: consumer code runs after it, from
/// the table's visits.
@available(anyAppleOS 27, *)
final class StandaloneQUICDriver<Consumer: QUICStreamConsumer & ~Copyable> {
    /// The QUIC connection. Released with the driver, which detaches everything it holds.
    private var connection: StandaloneQUICConnection
    /// The connection's clock, timers, asyncs and events.
    private let environment: StandaloneEnvironment

    let role: Role
    let localAddress: SocketAddress
    /// The address of the peer, as the connection channel reports it.
    let remoteAddress: SendableAddress
    /// The peer's address as SwiftNetwork compares it, which ignores IPv6 flow information and scope
    /// IDs, unlike `SocketAddress`.
    private let remoteEndpointType: AddressEndpoint.AddressEndpointType

    private let eventLoop: any EventLoop
    private var logger: Logger

    /// The connection's stream table, which the driver creates with itself as its backend.
    private(set) var streamTable: QUICStreamTable<Consumer>?

    /// The channel, until it has gone inactive.
    private var channelView: QUICConnectionChannel<Consumer>.ConnectionView?

    /// The connection's lifecycle as the channel sees it: when a close is local, and which error
    /// the channel reports.
    private var connectionStateMachine = QUICConnectionStateMachine()

    /// Where outbound datagrams are built, and their buffers recycled.
    private let framePool: FramePool
    /// Groups the outbound datagrams into runs for the transport.
    private var coalescer: GSOCoalescer

    /// Datagrams received in the current read loop, handed to the connection when it ends.
    private var inbound: FrameArray

    /// Whether a read loop is in progress: output goes out when it ends.
    private var inReadLoop: Bool
    /// Whether the connection was told that outbound data is batched.
    private var batching: Bool
    /// Whether an output drain is scheduled for the next loop tick.
    private var drainScheduled: Bool
    /// Whether the connection queued output since the last drain.
    private var outputReady: Bool

    /// Whether the driver is taking the connection's events; a call made meanwhile leaves its
    /// events for the loop in progress.
    private var isProcessingEvents: Bool

    /// The connection's timer: when it's armed for, and its handle.
    private var timer: (deadline: NIODeadline, callback: NIOScheduledCallback)?

    /// Wakes the driver when the connection asks for a turn from another thread.
    private let wakeup: Wakeup

    #if DEBUG
    /// Runs when the driver is released, so tests can check nothing keeps it alive.
    var _forTesting_onDeinit: (() -> Void)?

    deinit {
        self._forTesting_onDeinit?()
    }
    #endif

    private init(
        connection: consuming StandaloneQUICConnection,
        role: Role,
        localAddress: SocketAddress,
        remoteAddress: SocketAddress,
        framePool: FramePool,
        maxSegments: Int,
        eventLoop: any EventLoop,
        logger: Logger
    ) {
        self.environment = connection.environment
        self.connection = connection
        self.role = role
        self.localAddress = localAddress
        self.remoteAddress = SendableAddress(remoteAddress)
        self.remoteEndpointType = remoteAddress.addressEndpointType
        self.eventLoop = eventLoop
        self.logger = logger
        self.streamTable = nil
        self.channelView = nil
        self.framePool = framePool
        self.coalescer = GSOCoalescer(remoteAddress: remoteAddress, framePool: framePool, maxSegments: maxSegments)
        self.inbound = FrameArray(capacity: 16)
        self.inReadLoop = false
        self.batching = false
        self.drainScheduled = false
        self.outputReady = false
        self.isProcessingEvents = false
        self.timer = nil
        self.wakeup = Wakeup(eventLoop: eventLoop)
    }

    // MARK: - Creation

    /// Creates a client connection, and starts its handshake.
    ///
    /// - Parameters:
    ///   - configuration: The connection's configuration.
    ///   - sourceConnectionID: The client's source connection ID.
    ///   - serverName: The server name the server's certificate is verified for.
    ///   - asyncVerifier: Verifies the server's identity when using X.509 authentication.
    ///   - localAddress: The address the connection sends from.
    ///   - remoteAddress: The address of the server.
    ///   - eventLoop: The event loop the connection runs on.
    ///   - logger: The connection's logger.
    static func client(
        configuration: QUICConfiguration,
        sourceConnectionID: QUICConnectionID,
        serverName: String?,
        asyncVerifier: AsyncVerifier?,
        localAddress: SocketAddress,
        remoteAddress: SocketAddress,
        eventLoop: any EventLoop,
        logger: Logger
    ) throws -> StandaloneQUICDriver<Consumer> {
        guard let serverName else {
            throw QUICError.tlsConfigurationIncomplete
        }
        let options = try QUICStreamProtocol.options(from: configuration)
        // 'forceVersionNegotiation' is client-only.
        options.connectionOptions.forceVersionNegotiation = configuration.forceVersionNegotiation
        options.tlsOptions = try .clientOptions(
            from: configuration,
            asyncVerifier: asyncVerifier,
            serverName: serverName
        )
        return try Self.make(
            options: options,
            configuration: configuration,
            role: .client,
            sourceConnectionID: sourceConnectionID,
            statelessResetToken: nil,
            localAddress: localAddress,
            remoteAddress: remoteAddress,
            eventLoop: eventLoop,
            logger: logger
        )
    }

    /// Creates a server connection for a client's Initial.
    ///
    /// - Parameters:
    ///   - configuration: The connection's configuration.
    ///   - sourceConnectionID: The server's source connection ID.
    ///   - statelessResetTokenGenerator: Derives the stateless reset token sent with the connection
    ///     ID.
    ///   - authenticator: Verifies the client's identity, if the server asks for one.
    ///   - localAddress: The address the connection sends from.
    ///   - remoteAddress: The address of the client.
    ///   - eventLoop: The event loop the connection runs on.
    ///   - logger: The connection's logger.
    static func server(
        configuration: QUICConfiguration,
        sourceConnectionID: QUICConnectionID,
        statelessResetTokenGenerator: any QUICStatelessResetToken.Generator,
        authenticator: Authenticator?,
        localAddress: SocketAddress,
        remoteAddress: SocketAddress,
        eventLoop: any EventLoop,
        logger: Logger
    ) throws -> StandaloneQUICDriver<Consumer> {
        guard let authConfig = configuration.authenticationConfiguration else {
            // Either keys for raw public key authentication or certificates are required.
            throw QUICError.tlsConfigurationIncomplete
        }
        guard let serverName = configuration.serverName else {
            throw QUICError.tlsConfigurationIncomplete
        }
        let options = try QUICStreamProtocol.options(from: configuration)
        // 'retry' is a server-only option.
        options.connectionOptions.retry = configuration.sendRetry
        options.tlsOptions = try .serverOptions(
            from: configuration,
            authConfig: authConfig,
            authenticator: authenticator,
            serverName: serverName
        )
        // The token for the handshake connection ID. Only a server transmits it, and zero-length
        // connection IDs have no token to derive.
        let statelessResetToken =
            sourceConnectionID.length > 0
            ? statelessResetTokenGenerator.token(for: sourceConnectionID).token : nil
        return try Self.make(
            options: options,
            configuration: configuration,
            role: .server,
            sourceConnectionID: sourceConnectionID,
            statelessResetToken: statelessResetToken,
            localAddress: localAddress,
            remoteAddress: remoteAddress,
            eventLoop: eventLoop,
            logger: logger
        )
    }

    private static func make(
        options: ProtocolOptions<QUICStreamProtocol>,
        configuration: QUICConfiguration,
        role: Role,
        sourceConnectionID: QUICConnectionID,
        statelessResetToken: SwiftNetwork.QUICStatelessResetToken?,
        localAddress: SocketAddress,
        remoteAddress: SocketAddress,
        eventLoop: any EventLoop,
        logger: Logger
    ) throws -> StandaloneQUICDriver<Consumer> {
        // '!' is okay: `options(from:)` throws if this isn't set.
        let perProtocolOptions = options.perProtocolOptions!
        // The handler routes the connection IDs it issues itself.
        perProtocolOptions.quicConnectionOptions.disableAutomaticNewConnectionIDs = true
        if let statelessResetToken {
            perProtocolOptions.quicConnectionOptions.initialStatelessResetToken = statelessResetToken
        }
        sourceConnectionID.withUnsafeBufferPointer { bufferPointer in
            perProtocolOptions.quicConnectionOptions.sourceConnectionID = Array(bufferPointer)
        }

        let environment = StandaloneEnvironment(
            identifier: "swift-nio-quic-standalone-\(role.description)",
            now: Self.instant(for: eventLoop.now)
        )
        // The link builds no frame larger than this, and an Initial fills a frame of the initial
        // packet size.
        environment.maximumOutputSize = max(1500, configuration.initialPacketSize.size(forClientInitial: nil))

        #if os(Linux) || os(Android)
        let framePool = FramePool.makePool(forGSO: true)
        let maxSegments = 64
        #else
        let framePool = FramePool.makePool(forGSO: false)
        let maxSegments = 1
        #endif
        environment.setOutputFrameProvider { size in
            framePool.takeOrCreateFrame(minimumSize: size)
        }

        let connection = try StandaloneQUICConnection(
            options: options,
            isServer: role == .server,
            local: localAddress.toEndpoint(),
            remote: remoteAddress.toEndpoint(),
            environment: environment,
            // A flow is released when its slot in the stream table is, which can be after its
            // disconnect: the table reads what the stream left first.
            releasesFlowsOnDisconnect: false
        )

        let driver = StandaloneQUICDriver(
            connection: connection,
            role: role,
            localAddress: localAddress,
            remoteAddress: remoteAddress,
            framePool: framePool,
            maxSegments: maxSegments,
            eventLoop: eventLoop,
            logger: logger
        )
        driver.streamTable = QUICStreamTable(role: role, driver: driver)
        // The wake-up reaches the driver once the channel exists, see `setDriver(_:)`.
        environment.scheduler.onWorkAvailable = { [wakeup = driver.wakeup] in
            wakeup.request()
        }

        if let keepAliveInterval = configuration.keepAliveInterval {
            // The connection keeps the interval until it connects. Unlike the SwiftNetwork stack's
            // stream handlers, it takes the interval as it is, not in whole seconds; zero turns
            // keep-alives off.
            let metadata = driver.connection.getConnectionMetadata()?.connectionMetadata
            metadata?.setKeepalive(keepAlive: NetworkDuration(duration: keepAliveInterval))
        }

        driver.advanceClock()
        driver.connection.connect()
        driver.afterCall()
        return driver
    }

    // MARK: - Clock

    /// The connection's time for an event loop deadline. Offset by a nanosecond, as standalone time
    /// must be greater than zero, and embedded event loops start at zero.
    private static func instant(for deadline: NIODeadline) -> NetworkClock.Instant {
        let nanoseconds = Int64(clamping: deadline.uptimeNanoseconds)
        return .zero + .nanoseconds(nanoseconds == .max ? nanoseconds : nanoseconds + 1)
    }

    /// The event loop deadline for a connection time. See ``instant(for:)``.
    private static func deadline(for instant: NetworkClock.Instant) -> NIODeadline {
        let nanoseconds = NetworkClock.Instant.zero.duration(to: instant).nanoseconds
        return .uptimeNanoseconds(UInt64(max(0, nanoseconds - 1)))
    }

    /// Moves the connection's clock to the event loop's time. Call before every call into the
    /// connection, so that it samples the time its input arrived at.
    private func advanceClock() {
        self.environment.scheduler.advance(to: Self.instant(for: self.eventLoop.now))
    }

    // MARK: - Driving

    /// Runs what the connection asked for, takes its events, and re-arms the timer.
    ///
    /// When the connection queued output outside a read loop, a drain is scheduled: a read loop drains
    /// when it ends.
    private func afterCall() {
        self.environment.turn()
        self.processEvents()
        self.rescheduleTimer()
        self.scheduleOutputDrainIfNeeded()
    }

    private func scheduleOutputDrainIfNeeded() {
        if self.inReadLoop || self.drainScheduled || !self.outputReady {
            return
        }
        guard let channelView = self.channelView else {
            return
        }
        self.drainScheduled = true
        channelView.drainOutbound()
    }

    /// The connection asked for a turn, possibly from another thread.
    fileprivate func workAvailable() {
        self.advanceClock()
        self.afterCall()
    }

    private func rescheduleTimer() {
        guard let next = self.environment.nextTimerDeadline else {
            return
        }
        let deadline = Self.deadline(for: next)
        if let timer = self.timer, timer.deadline <= deadline {
            // A timer that fires no later than needed is enough: if it fires early, it re-arms.
            return
        }
        self.timer?.callback.cancel()
        self.timer = nil
        do {
            let callback = try self.eventLoop.assumeIsolatedUnsafeUnchecked().scheduleCallback(
                at: deadline,
                handler: TimerHandler(driver: self)
            )
            self.timer = (deadline, callback)
        } catch {
            // The loop is shutting down.
        }
    }

    fileprivate func timerFired() {
        self.timer = nil
        self.environment.turn(now: Self.instant(for: self.eventLoop.now))
        self.processEvents()
        self.rescheduleTimer()
        if self.outputReady {
            self.channelView?.drainOutboundAndReconcileLifecycle()
        }
    }

    // MARK: - Events

    private func processEvents() {
        if self.isProcessingEvents {
            return
        }
        self.isProcessingEvents = true
        defer { self.isProcessingEvents = false }

        while let event = self.environment.nextEvent() {
            self.handle(event)
        }
    }

    private func handle(_ event: StandaloneEvent) {
        switch event {
        case .connected(nil):
            self.connectionConnected()
        case .connected(let flow?):
            self.streamTable?.standaloneStreamConnected(flow: flow, id: self.streamID(of: flow))
        case .newInboundFlow(let flow, let tag):
            self.streamTable?.standaloneInboundStream(flow: flow, id: QUICStreamID(rawValue: tag))
        case .inboundDataAvailable(let flow?):
            self.streamTable?.standaloneStream(flow: flow, events: .readable)
        case .outboundRoomAvailable(let flow?):
            self.streamTable?.standaloneStream(flow: flow, events: .writable)
        case .inboundAborted(let flow?, let error):
            self.streamTable?.standalonePeerResetStream(flow: flow, error: error)
        case .outboundAborted(let flow?, let error):
            self.streamTable?.standalonePeerStoppedSending(flow: flow, error: error)
        case .disconnected(let flow?, let error):
            self.streamTable?.standaloneStreamDisconnected(flow: flow, error: error)
        case .disconnected(nil, let error):
            self.connectionDisconnected(error: error)
        case .outboundDataReady:
            self.outputReady = true
        case .network:
            ()  // Connection IDs and paths: the driver issues no connection IDs and keeps one path.
        case .pathRemoved:
            ()  // The driver keeps only the primary path, which the connection never removes.
        case .inboundDataAvailable(nil), .outboundRoomAvailable(nil), .inboundAborted(nil, _),
            .outboundAborted(nil, _):
            ()  // Only flows report these.
        }
    }

    private func connectionConnected() {
        switch self.connectionStateMachine.receiveConnectedEvent() {
        case .logConnectionEstablished:
            self.logger.trace("Connection established")
        case .invalidTransition:
            return
        }
        // The driver attaches no datagram flow, so the peer can't be sent any.
        self.channelView?.handshakeCompleted(peerMaxDatagramFrameSize: 0)
    }

    private func connectionDisconnected(error: NetworkError?) {
        let (stateAction, errorAction) = self.connectionStateMachine.receiveDisconnectedEvent(error: error)
        if let errorAction {
            switch errorAction {
            case .abruptClose:
                _ = self.connectionStateMachine.abruptClose()
            }
        }

        switch stateAction {
        case .beginDraining(let error):
            // The connection has no closing or draining period of its own once it reports this.
            switch self.connectionStateMachine.completeDraining() {
            case .finalizeClosure:
                ()
            case .alreadyClosed:
                ()  // Closed straight away, for instance during the handshake.
            case .notDraining:
                self.logger.warning("Unexpected state when completing draining")
            }
            self.channelView?.connectionClosed(error: error)
        case .completeClosing:
            // The close was local: tell the channel, which may not have initiated it.
            self.channelView?.connectionClosed(error: nil)
        case .alreadyClosing:
            self.logger.trace("Already closing, ignoring disconnected event")
        case .invalidTransition:
            self.logger.warning("Invalid transition on disconnected event")
        }
    }

    // MARK: - Channel

    /// Sets the connection channel. Call once the channel exists, before any packet is fed in.
    func setDriver(_ channel: QUICConnectionChannel<Consumer>) {
        self.channelView = channel.connectionView
        // The cycle through the wake-up is broken in `dropChannelReferences()`.
        self.wakeup.target.value = self
        // The cycle through `outOfBandDrain` is broken in `dropChannelReferences()`.
        self.streamTable?.outOfBandDrain = {
            self.channelView?.drainStreams()
        }
    }

    /// Drops every reference the driver holds back to the channel, and stops driving the connection.
    ///
    /// The channel owns the driver; the driver's channel view, its stream table's `outOfBandDrain`,
    /// its timer and its wake-up each hold one back, a cycle that keeps both alive. The channel
    /// calls this once it has gone inactive.
    func dropChannelReferences() {
        self.channelView = nil
        self.streamTable?.outOfBandDrain = nil
        // The table holds the driver as its backend. `closeAll` normally retired it already.
        self.streamTable?.retireAnchor()
        self.timer?.callback.cancel()
        self.timer = nil
        self.environment.scheduler.onWorkAvailable = nil
        self.wakeup.target.value = nil
        self.environment.setOutputFrameProvider(nil)
        self.inbound.finalizeAllFramesAsFailed()
        self.coalescer.finalizeAllFramesAsFailed()
    }

    var isTerminating: Bool {
        self.connectionStateMachine.isTerminating
    }

    // MARK: - Datagrams in and out

    /// Queues a datagram from the peer for ``receivePacketsComplete()``.
    ///
    /// - Returns: The number of bytes accepted, `0` if the datagram was dropped.
    @discardableResult
    func receivePacket(_ envelope: AddressedEnvelope<ByteBuffer>) -> Int {
        let remoteAddress = envelope.remoteAddress
        if remoteAddress != self.remoteAddress.value && remoteAddress.addressEndpointType != self.remoteEndpointType {
            // RFC 9000, Section 9: "If a client receives packets from an unknown server address, the
            // client MUST discard these packets." This driver doesn't follow a client to a new
            // address yet either.
            self.logger.trace(
                "Dropping packet from an unknown address",
                metadata: [LoggingKeys.packetRemoteAddress: "\(remoteAddress)"]
            )
            return 0
        }

        if !self.inReadLoop {
            self.inReadLoop = true
            self.streamTable?.inReadLoop = true
            self.setBatching(true)
        }

        var data = envelope.data
        data.withUnsafeMutableReadableBytesWithStorageManagement2 { buffer, owner in
            self.inbound.add(frame: Frame(customBuffer: buffer, owner: owner))
        }
        return envelope.data.readableBytes
    }

    /// Hands the connection every datagram queued since the last call.
    func receivePacketsComplete() {
        if self.inbound.isEmpty {
            return
        }
        self.advanceClock()
        self.connection.receiveFromBelow(path: self.connection.primaryPath, self.inbound.drainArray())
        self.afterCall()
    }

    /// Ends the read loop, which also hands the connection's batched output over to be sent.
    func exitReadLoop() {
        self.setBatching(false)
        self.inReadLoop = false
        self.streamTable?.inReadLoop = false
    }

    private func setBatching(_ enabled: Bool) {
        if self.batching == enabled {
            return
        }
        self.batching = enabled
        // Batching keeps the connection from building (most) datagrams until it ends, so that the
        // read loop's writes are packed into as few datagrams as they fit.
        self.advanceClock()
        self.connection.applicationEvent(enabled ? .outboundDataBatchStart : .outboundDataBatchEnd)
        self.afterCall()
    }

    /// Writes every datagram the connection queued to `transport`.
    func drainPacketsToSend(to transport: some QUICTransport) {
        self.drainScheduled = false
        self.outputReady = false
        self.coalescer.append(frames: self.connection.takeOutbound(path: self.connection.primaryPath))
        while let packet = self.coalescer.next() {
            transport.writeDatagram(packet, promise: nil)
        }
    }

    // MARK: - Closing

    /// Closes the connection.
    ///
    /// The CONNECTION\_CLOSE is queued for ``drainPacketsToSend(to:)``, which the channel calls next.
    ///
    /// - Returns: Whether the close was initiated, `false` if the connection was already closing.
    func close(isApplicationClose: Bool, errorCode: Int64, reason: String) -> Bool {
        if self.connectionStateMachine.isTerminating {
            return false
        }
        switch self.connectionStateMachine.initiateClose(
            sendApplicationClose: isApplicationClose,
            errorCode: errorCode,
            reason: reason
        ) {
        case .sendCloseFrame:
            ()
        case .alreadyClosing:
            return false
        }

        let error: NetworkError?
        if isApplicationClose {
            error = NetworkError(quicApplicationError: UInt64(errorCode), reason: reason)
        } else if let transportError = QUICTransportError(UInt64(errorCode), reason) {
            error = NetworkError(quicTransportError: transportError)
        } else {
            // Not a transport error code: close without one.
            error = nil
        }

        self.advanceClock()
        self.connection.disconnect(error: error)
        self.afterCall()
        return true
    }

    /// Streams run through the stream table, which closes them: there are no stream channels.
    func closeAllStreams() -> [EventLoopFuture<Void>] {
        []
    }

    /// The consumer learns that the connection closes through its stream table.
    func quiesceStreams() {}

    /// The driver attaches no datagram flow yet.
    func writeDatagram(_ datagram: ByteBuffer) -> Bool {
        false
    }

    func flushDatagrams() {}

    // MARK: - Streams

    /// Opens a stream on the connection; it connects with ``connectStream(_:)``.
    func openStream(unidirectional: Bool) throws(NetworkError) -> StandaloneFlowID {
        try self.connection.openStream(unidirectional: unidirectional)
    }

    /// Connects a stream the local peer opened. The stream gets its ID with the `connected` event,
    /// which is taken before this returns if the peer's limits allow the stream now.
    func connectStream(_ flow: StandaloneFlowID) {
        self.advanceClock()
        self.connection.connect(flow: flow)
        self.afterCall()
    }

    /// The stream's ID, once the connection has assigned one.
    private func streamID(of flow: StandaloneFlowID) -> QUICStreamID? {
        let metadata = self.connection.getMetadata(flow: flow) as ProtocolMetadata<QUICProtocol>?
        return metadata?.streamID.map { QUICStreamID(rawValue: $0) }
    }

    /// Takes whatever the connection holds for the stream, or nothing.
    func receiveStreamData(_ flow: StandaloneFlowID) -> FrameArray {
        self.advanceClock()
        let received: FrameArray?
        do throws(NetworkError) {
            received = try self.connection.receiveStreamData(flow: flow, minimumBytes: 1, maximumBytes: .max)
        } catch {
            // Nothing readable: the connection reports what went wrong as a disconnect.
            received = nil
        }
        // Reading may let the connection extend the peer's flow control credit.
        self.afterCall()

        switch consume received {
        case .some(let frames):
            return frames
        case .none:
            return FrameArray()
        }
    }

    /// How many bytes the connection takes for the stream right now.
    func outboundRoomAvailable(_ flow: StandaloneFlowID) -> Int {
        do throws(NetworkError) {
            return try self.connection.outboundRoomAvailable(flow: flow)
        } catch {
            return 0  // Not connected yet, or the send side is finished.
        }
    }

    /// Hands `frames` to the connection for the stream.
    func sendStreamData(_ frames: consuming FrameArray, on flow: StandaloneFlowID) throws {
        self.advanceClock()
        defer { self.afterCall() }
        try self.connection.sendStreamData(flow: flow, frames, early: false)
    }

    /// Aborts the stream's receive side, which sends STOP\_SENDING.
    func abortInbound(_ flow: StandaloneFlowID, error: NetworkError?) {
        self.advanceClock()
        try? self.connection.abortInbound(flow: flow, error: error)
        self.afterCall()
    }

    /// Aborts the stream's send side, which sends RESET\_STREAM.
    func abortOutbound(_ flow: StandaloneFlowID, error: NetworkError?) {
        self.advanceClock()
        try? self.connection.abortOutbound(flow: flow, error: error)
        self.afterCall()
    }

    /// Disconnects the stream and releases its flow, after which it takes no calls.
    func closeStream(_ flow: StandaloneFlowID, error: NetworkError?) {
        self.advanceClock()
        self.connection.disconnect(flow: flow, error: error)
        self.connection.teardown(flow: flow)
        self.afterCall()
    }
}

// MARK: - Connection protocol

@available(anyAppleOS 27, *)
extension StandaloneQUICDriver: QUICConnectionProtocol where Consumer: ~Copyable {}

// MARK: - Timer and wake-up

@available(anyAppleOS 27, *)
extension StandaloneQUICDriver where Consumer: ~Copyable {
    /// Calls the driver when its timer fires.
    fileprivate struct TimerHandler: NIOScheduledCallbackHandler {
        let driver: StandaloneQUICDriver<Consumer>

        func handleScheduledCallback(eventLoop: some EventLoop) {
            self.driver.timerFired()
        }
    }

    /// Hands the connection's requests for a turn, which may come from another thread (an
    /// asynchronous certificate verification), to the event loop. Requests made before the driver
    /// gets its turn are served together.
    fileprivate final class Wakeup: Sendable {
        /// The driver to wake, until it stops driving its connection.
        let target: NIOLoopBoundBox<StandaloneQUICDriver<Consumer>?>
        private let isRequested: Atomic<Bool>
        private let eventLoop: any EventLoop

        init(eventLoop: any EventLoop) {
            // Empty, so that it can be made off the event loop.
            self.target = NIOLoopBoundBox.makeEmptyBox(valueType: StandaloneQUICDriver<Consumer>.self, eventLoop: eventLoop)
            self.isRequested = Atomic(false)
            self.eventLoop = eventLoop
        }

        /// Asks for a turn. Safe from any thread.
        func request() {
            if self.isRequested.exchange(true, ordering: .acquiringAndReleasing) {
                return  // A turn is already on its way.
            }
            self.eventLoop.execute {
                self.isRequested.store(false, ordering: .releasing)
                self.target.value?.workAvailable()
            }
        }
    }
}
