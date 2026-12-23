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

import Foundation
import Logging
import NIOConcurrencyHelpers
import NIOCore
import NIOEmbedded
import NIOTestUtils
import Testing

@testable import NIOQUIC

@Suite
struct QUICHandlerTests {
    private static let statelessResetKey = [UInt8](repeating: 0x5A, count: 32)

    @available(anyAppleOS 27, *)
    private final class Fixture {
        let eventLoop: EmbeddedEventLoop
        let channel: EmbeddedChannel
        let serverHandler: QUICHandler<QUICStreamChannels>
        let channelHandler: MockChannelHandler
        var randomNumberGenerator: any RandomNumberGenerator

        init() throws {
            self.eventLoop = EmbeddedEventLoop()
            self.channel = EmbeddedChannel(loop: self.eventLoop)
            self.channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)
            let channelHandler = NIOLoopBound(MockChannelHandler(), eventLoop: self.eventLoop)
            self.channelHandler = channelHandler.value
            self.randomNumberGenerator = SystemRandomNumberGenerator()
            self.serverHandler = try QUICHandlerTests.makeHandler(
                channel: self.channel,
                channelHandler: channelHandler,
                connectionIDLength: Int(QUICConnectionID.randomIDLength)
            )
            try self.channel.pipeline.syncOperations.addHandler(self.serverHandler)
        }

        func close() throws {
            try self.channel.close().wait()
        }
    }

    @available(anyAppleOS 27, *)
    private func withFixture(_ body: (Fixture) throws -> Void) throws {
        let fixture = try Fixture()
        do {
            try body(fixture)
            try fixture.close()
        } catch {
            try? fixture.close()
            throw error
        }
    }

    /// Creates a server handler which derives its stateless reset tokens from ``statelessResetKey``.
    @available(anyAppleOS 27, *)
    private static func makeHandler(
        channel: EmbeddedChannel,
        channelHandler: NIOLoopBound<MockChannelHandler>,
        connectionIDLength: Int,
        publicKeyPath: String = TestResources.testPublicKeyPath,
        privateKeyPath: String = TestResources.testPrivateKeyPath,
        connectionLimits: QUICConnectionLimits = .unlimited
    ) throws -> QUICHandler<QUICStreamChannels> {
        let (handler, _) = try QUICHandler<QUICStreamChannels>.makeHandlerAndConnectionMultiplexer(
            channel: channel,
            quicConfiguration: .forServer(
                serverName: "quic-test.local",
                authenticationConfiguration: .rawPublicKeys(
                    publicKeyFilePath: publicKeyPath,
                    privateKeyFilePath: privateKeyPath
                ),
                applicationProtocols: []
            ),
            connectionLimits: connectionLimits,
            logger: Logger(label: "Test"),
            inboundStreamChannelInitializer: { channel in
                do {
                    try channel.pipeline.syncOperations.addHandler(channelHandler.value)
                    return channel.eventLoop.makeSucceededVoidFuture()
                } catch {
                    return channel.eventLoop.makeFailedFuture(error)
                }
            },
            connectionIDGenerator: QUICConnectionID.RandomGenerator(
                connectionIDLength: connectionIDLength
            ),
            statelessResetTokenGenerator: .defaultWithUserProvidedKey(Self.statelessResetKey)
        )
        return handler
    }

    @available(anyAppleOS 27, *)
    @Test func testShutdownGracefully_whenNoOpenConnection() throws {
        try self.withFixture { fixture in
            let promise = fixture.eventLoop.makePromise(of: Void.self)
            fixture.serverHandler.shutdownGracefully(deadline: .now(), promise: promise)

            try promise.futureResult.wait()
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testShutdownGracefully_whenAlreadyShutDown() throws {
        try self.withFixture { fixture in
            let promise = fixture.eventLoop.makePromise(of: Void.self)
            fixture.serverHandler.shutdownGracefully(deadline: .now(), promise: promise)
            try promise.futureResult.wait()

            let promise2 = fixture.eventLoop.makePromise(of: Void.self)
            fixture.serverHandler.shutdownGracefully(deadline: .now(), promise: promise2)
            try promise2.futureResult.wait()
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelShouldQuiesce_stopsAcceptingNewConnections() throws {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)
        let acceptedConnections = NIOLockedValueBox<[any Channel]>([])
        let handler = Self.makeHandlerWithConnectionAccess(
            channel: channel,
            channelHandler: NIOLoopBound(MockChannelHandler(), eventLoop: eventLoop),
            connectionIDLength: Int(QUICConnectionID.randomIDLength),
            connectionLimits: .unlimited,
            onConnectionAccepted: { connection in acceptedConnections.withLockedValue { $0.append(connection) } }
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        // Accept a connection before quiescing.
        try self.fireInitial(.random(using: &rng), on: channel, using: &rng)
        let connection = try #require(acceptedConnections.withLockedValue { $0 }.first)

        // Now fire the `ChannelShouldQuiesceEvent`.
        channel.pipeline.fireUserInboundEventTriggered(ChannelShouldQuiesceEvent())

        // Any new connection attempt should be dropped.
        try self.fireInitial(.random(using: &rng), on: channel, using: &rng)
        #expect(acceptedConnections.withLockedValue { $0 }.count == 1)

        eventLoop.run()
        try connection.closeFuture.wait()
    }

    @available(anyAppleOS 27, *)
    @Test func testCreateOutboundConnection_whenHandlerHasNoConsumer_fails() throws {
        try self.withFixture { fixture in
            let future = fixture.serverHandler.createOutboundConnection(
                serverName: "quic-test.local",
                remoteAddress: try SocketAddress(ipAddress: "127.0.0.1", port: 4433)
            )

            #expect(throws: QUICError.noStreamConsumer) {
                try future.wait()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenVersionNegotiation() throws {
        let connectionID = QUICConnectionID(
            bytes: [
                1, 1, 1, 1, 1,
                1, 1, 1, 0, 0,
                0, 0, 0, 0, 0,
                0, 0, 0, 0, 0,
            ],
            length: 8
        )
        let packet = QUICPackets.versionNegotiation(destinationID: connectionID, sourceID: connectionID)
        let buffer = ByteBuffer(bytes: packet)
        let outboundHeader = buffer.parseQUICPacketHeader(
            destinationIDLength: 8
        )
        #expect(outboundHeader?.sourceConnectionID == connectionID)
        #expect(outboundHeader?.destinationConnectionID == connectionID)
        #expect(outboundHeader?.type == .versionNegotiation)
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenVersionNegotiation_andEmptySCID() throws {
        let connectionID = QUICConnectionID(
            bytes: [
                1, 1, 1, 1, 1,
                1, 1, 1, 0, 0,
                0, 0, 0, 0, 0,
                0, 0, 0, 0, 0,
            ],
            length: 8
        )
        let packet = QUICPackets.versionNegotiation(destinationID: connectionID, sourceID: nil, payloadLength: 6)
        let buffer = ByteBuffer(bytes: packet)
        let outboundHeader = buffer.parseQUICPacketHeader(
            destinationIDLength: 8
        )

        #expect(outboundHeader?.destinationConnectionID == connectionID)
        #expect(outboundHeader?.sourceConnectionID?.length == 0)
        #expect(outboundHeader?.type == .versionNegotiation)
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenVersionNegotiation_andEmptyDCID() throws {
        let connectionID = QUICConnectionID(
            bytes: [
                1, 1, 1, 1, 1,
                1, 1, 1, 0, 0,
                0, 0, 0, 0, 0,
                0, 0, 0, 0, 0,
            ],
            length: 8
        )
        let packet = QUICPackets.versionNegotiation(destinationID: nil, sourceID: connectionID, payloadLength: 6)
        let buffer = ByteBuffer(bytes: packet)
        let outboundHeader = buffer.parseQUICPacketHeader(
            destinationIDLength: 8
        )
        #expect(outboundHeader?.destinationConnectionID.length == 0)
        #expect(outboundHeader?.sourceConnectionID == connectionID)
        #expect(outboundHeader?.type == .versionNegotiation)
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenVersionNegotiation_andEmptyDCID_andEmptySCID() throws {
        let packet = QUICPackets.versionNegotiation(destinationID: nil, sourceID: nil, payloadLength: 14)
        let buffer = ByteBuffer(bytes: packet)
        let outboundHeader = buffer.parseQUICPacketHeader(
            destinationIDLength: 1
        )
        #expect(outboundHeader?.sourceConnectionID?.length == 0)
        #expect(outboundHeader?.destinationConnectionID.length == 0)
        #expect(outboundHeader?.type == .versionNegotiation)
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenForcedVersionNegotiationPattern() throws {
        // RFC 9000 §15: versions matching 0x?a?a?a?a are reserved to force a version
        // negotiation exchange and must be treated as an unsupported version.
        let connectionID = QUICConnectionID(
            bytes: [
                1, 1, 1, 1, 1,
                1, 1, 1, 0, 0,
                0, 0, 0, 0, 0,
                0, 0, 0, 0, 0,
            ],
            length: 8
        )
        let packet = QUICPackets.versionNegotiation(
            destinationID: connectionID,
            sourceID: connectionID,
            version: [0x1a, 0x2a, 0x3a, 0x4a]
        )
        let buffer = ByteBuffer(bytes: packet)
        let outboundHeader = buffer.parseQUICPacketHeader(
            destinationIDLength: 8
        )
        #expect(outboundHeader?.sourceConnectionID == connectionID)
        #expect(outboundHeader?.destinationConnectionID == connectionID)
        #expect(outboundHeader?.type == .versionNegotiation)
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelReadComplete_whenNoWrite() throws {
        try self.withFixture { fixture in
            fixture.channel.pipeline.fireChannelReadComplete()

            let outbound = try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self)
            #expect(outbound == nil)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelReadComplete_whenSingleWrite() throws {
        try self.withFixture { fixture in
            let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
            let message = AddressedEnvelope<ByteBuffer>(
                remoteAddress: address,
                data: .init()
            )
            fixture.serverHandler.writeDatagram(message, promise: nil)

            fixture.channel.pipeline.fireChannelReadComplete()

            let outbound = try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self)
            #expect(outbound == message)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelReadComplete_whenSingleWriteWhichIsFlushed() throws {
        try self.withFixture { fixture in
            let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
            let message = AddressedEnvelope<ByteBuffer>(
                remoteAddress: address,
                data: .init()
            )
            fixture.serverHandler.writeDatagram(message, promise: nil)
            fixture.serverHandler.flush()

            var outbound = try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self)
            #expect(outbound == message)

            fixture.channel.pipeline.fireChannelReadComplete()

            outbound = try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self)
            #expect(outbound == nil)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testWriteFromChildChannel() throws {
        try self.withFixture { fixture in
            let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
            let message = AddressedEnvelope<ByteBuffer>(
                remoteAddress: address,
                data: .init()
            )

            fixture.serverHandler.writeDatagram(message, promise: nil)
            fixture.channel.flush()

            let outbound = try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self)
            #expect(outbound == message)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testFlushFromChildChannel() throws {
        try self.withFixture { fixture in
            let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
            let message = AddressedEnvelope<ByteBuffer>(
                remoteAddress: address,
                data: .init()
            )
            fixture.serverHandler.writeDatagram(message, promise: nil)

            fixture.serverHandler.flush()

            let outbound = try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self)
            #expect(outbound == message)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testFlushFromChildChannel_whenReading() throws {
        try self.withFixture { fixture in
            let packet = QUICPackets.initial(
                destinationID: .random(using: &fixture.randomNumberGenerator),
                sourceID: .random(using: &fixture.randomNumberGenerator),
                token: [],
                version: 1
            )
            let buffer = ByteBuffer(bytes: packet)
            let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
            let data = AddressedEnvelope<ByteBuffer>(
                remoteAddress: address,
                data: buffer
            )
            fixture.channel.pipeline.fireChannelRead(data)

            fixture.serverHandler.flush()

            let outbound = try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self)
            #expect(outbound == nil)
        }
    }

    // MARK: - Stateless reset

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenUnroutableShortHeaderPacket_sendsStatelessReset() throws {
        try self.withFixture { fixture in
            let connectionID = QUICConnectionID.random(using: &fixture.randomNumberGenerator)
            let packet = QUICPackets.shortHeader(destinationID: connectionID, payloadLength: 31)
            let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
            fixture.channel.pipeline.fireChannelRead(
                AddressedEnvelope<ByteBuffer>(remoteAddress: address, data: ByteBuffer(bytes: packet))
            )
            fixture.channel.pipeline.fireChannelReadComplete()

            let outbound = try #require(try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self))
            #expect(outbound.remoteAddress == address)
            // The reset must be smaller than its trigger (RFC 9000 § 10.3.3) and carry the token the
            // peer would have received for this connection ID.
            #expect(outbound.data.readableBytes < packet.count)
            let tokenBytes = Array(outbound.data.readableBytesView.suffix(16))
            #expect(
                QUICStatelessResetToken(tokenBytes.span)
                    == QUICStatelessResetToken.HMACSHA256Generator(key: Self.statelessResetKey).token(for: connectionID)
            )
            #expect(try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self) == nil)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenUnroutableLongHeaderPacket_sendsNoStatelessReset() throws {
        try self.withFixture { fixture in
            // Handshake packets are only used before the peer has a token to compare a reset against.
            let packet = QUICPackets.handshake(
                destinationID: .random(using: &fixture.randomNumberGenerator),
                sourceID: .random(using: &fixture.randomNumberGenerator),
                version: 1
            )
            let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
            fixture.channel.pipeline.fireChannelRead(
                AddressedEnvelope<ByteBuffer>(remoteAddress: address, data: ByteBuffer(bytes: packet))
            )
            fixture.channel.pipeline.fireChannelReadComplete()

            #expect(try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self) == nil)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenUnroutableShortHeaderPacketIsTooSmall_sendsNoStatelessReset() throws {
        try self.withFixture { fixture in
            // No valid reset fits below 21 bytes, so this packet cannot be answered.
            // Header is 9 bytes + 12 bytes payload = 21 and the response needs to be smaller.
            let packet = QUICPackets.shortHeader(
                destinationID: .random(using: &fixture.randomNumberGenerator),
                payloadLength: 12
            )

            let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
            fixture.channel.pipeline.fireChannelRead(
                AddressedEnvelope<ByteBuffer>(remoteAddress: address, data: ByteBuffer(bytes: packet))
            )
            fixture.channel.pipeline.fireChannelReadComplete()

            #expect(try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self) == nil)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenConnectionIDsAreZeroLength_sendsNoStatelessReset() throws {
        // With zero-length connection IDs there is nothing to derive a token from
        // (RFC 9000 § 10.3.2).
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)
        let handler = try Self.makeHandler(
            channel: channel,
            channelHandler: NIOLoopBound(MockChannelHandler(), eventLoop: eventLoop),
            connectionIDLength: 0
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        let zeroLengthCID = QUICConnectionID(bytes: InlineArray(repeating: 0), length: 0)
        let packet = QUICPackets.shortHeader(destinationID: zeroLengthCID, payloadLength: 39)
        let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
        channel.pipeline.fireChannelRead(
            AddressedEnvelope<ByteBuffer>(remoteAddress: address, data: ByteBuffer(bytes: packet))
        )
        channel.pipeline.fireChannelReadComplete()

        #expect(try channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self) == nil)
    }

    // MARK: - Parsing failures

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenPacketFailsToParse_doesNotFireError() throws {
        try self.withFixture { fixture in
            let recorder = ErrorRecordingHandler()
            try fixture.channel.pipeline.syncOperations.addHandler(recorder)

            let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
            fixture.channel.pipeline.fireChannelRead(
                AddressedEnvelope<ByteBuffer>(remoteAddress: address, data: ByteBuffer())
            )
            fixture.channel.pipeline.fireChannelReadComplete()

            #expect(recorder.errors.isEmpty)
            #expect(try fixture.channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self) == nil)
        }
    }

    // MARK: - Connection limits

    /// Fires an short-header packet for `destinationID` and returns whether it is now routable:
    /// a probing short-header packet for the same ID either gets no reply (routed to a real
    /// connection) or a stateless reset (never registered, i.e. dropped).
    @available(anyAppleOS 27, *)
    private func isRoutable(_ destinationID: QUICConnectionID, on channel: EmbeddedChannel) throws -> Bool {
        let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
        let probe = QUICPackets.shortHeader(destinationID: destinationID, payloadLength: 31)
        channel.pipeline.fireChannelRead(
            AddressedEnvelope<ByteBuffer>(remoteAddress: address, data: ByteBuffer(bytes: probe))
        )
        channel.pipeline.fireChannelReadComplete()
        return try channel.readOutbound(as: AddressedEnvelope<ByteBuffer>.self) == nil
    }

    @available(anyAppleOS 27, *)
    private func fireInitial(
        _ destinationID: QUICConnectionID,
        on channel: EmbeddedChannel,
        using rng: inout any RandomNumberGenerator
    ) throws {
        let address = try SocketAddress(ipAddress: "127.0.0.0", port: 443)
        let packet = QUICPackets.initial(
            destinationID: destinationID,
            sourceID: .random(using: &rng),
            token: [],
            version: 1
        )
        channel.pipeline.fireChannelRead(
            AddressedEnvelope<ByteBuffer>(remoteAddress: address, data: ByteBuffer(bytes: packet))
        )
        channel.pipeline.fireChannelReadComplete()
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_withUnlimitedConnectionLimits_acceptsEveryConnection() throws {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)
        let handler = try Self.makeHandler(
            channel: channel,
            channelHandler: NIOLoopBound(MockChannelHandler(), eventLoop: eventLoop),
            connectionIDLength: Int(QUICConnectionID.randomIDLength),
            connectionLimits: .unlimited
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        // Enough connections that an accidental small limit would drop some.
        var accepted: [QUICConnectionID] = []
        for _ in 0..<100 {
            let id = QUICConnectionID.random(using: &rng)
            try self.fireInitial(id, on: channel, using: &rng)
            accepted.append(id)
        }

        for id in accepted {
            #expect(try self.isRoutable(id, on: channel))
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_withDefaultConnectionLimits_dropsConnectionsBeyondTheRateLimitBurst() throws {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)
        // No `connectionLimits`, so the handler uses `QUICConnectionLimits.default`.
        let (handler, _) = try QUICHandler<QUICStreamChannels>.makeHandlerAndConnectionMultiplexer(
            channel: channel,
            quicConfiguration: .forServer(
                serverName: "quic-test.local",
                authenticationConfiguration: .rawPublicKeys(
                    publicKeyFilePath: TestResources.testPublicKeyPath,
                    privateKeyFilePath: TestResources.testPrivateKeyPath
                ),
                applicationProtocols: []
            ),
            logger: Logger(label: "Test"),
            inboundStreamChannelInitializer: { channel in channel.eventLoop.makeSucceededVoidFuture() }
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        // The embedded loop's clock never moves here, so every connection arrives in one burst.
        // The default rate limit of 1,000 per second admits a burst of exactly 1,000.
        for _ in 0..<999 {
            let id = QUICConnectionID.random(using: &rng)
            try self.fireInitial(id, on: channel, using: &rng)
        }
        let thousandth = QUICConnectionID.random(using: &rng)
        let dropped = QUICConnectionID.random(using: &rng)
        try self.fireInitial(thousandth, on: channel, using: &rng)
        try self.fireInitial(dropped, on: channel, using: &rng)

        #expect(try self.isRoutable(thousandth, on: channel))
        #expect(try !self.isRoutable(dropped, on: channel))
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenActiveConnectionLimitReached_dropsFurtherConnections() throws {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)
        let handler = try Self.makeHandler(
            channel: channel,
            channelHandler: NIOLoopBound(MockChannelHandler(), eventLoop: eventLoop),
            connectionIDLength: Int(QUICConnectionID.randomIDLength),
            connectionLimits: .perHandler(activeLimit: 2)
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        let accepted1 = QUICConnectionID.random(using: &rng)
        let accepted2 = QUICConnectionID.random(using: &rng)
        let dropped = QUICConnectionID.random(using: &rng)

        try self.fireInitial(accepted1, on: channel, using: &rng)
        try self.fireInitial(accepted2, on: channel, using: &rng)
        try self.fireInitial(dropped, on: channel, using: &rng)

        #expect(try self.isRoutable(accepted1, on: channel))
        #expect(try self.isRoutable(accepted2, on: channel))
        #expect(try !self.isRoutable(dropped, on: channel))
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenHandshakeLimitReached_dropsFurtherConnectionsEvenUnderActiveLimit() throws {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)
        let handler = try Self.makeHandler(
            channel: channel,
            channelHandler: NIOLoopBound(MockChannelHandler(), eventLoop: eventLoop),
            connectionIDLength: Int(QUICConnectionID.randomIDLength),
            connectionLimits: .perHandler(activeLimit: 10, handshakeLimit: 1)
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        let accepted = QUICConnectionID.random(using: &rng)
        let dropped = QUICConnectionID.random(using: &rng)

        try self.fireInitial(accepted, on: channel, using: &rng)
        try self.fireInitial(dropped, on: channel, using: &rng)

        // Dropped for the handshake limit alone: the active limit (10) has plenty of room.
        #expect(try self.isRoutable(accepted, on: channel))
        #expect(try !self.isRoutable(dropped, on: channel))
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenNewConnectionRateLimitReached_dropsFurtherConnections() throws {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)
        let handler = try Self.makeHandler(
            channel: channel,
            channelHandler: NIOLoopBound(MockChannelHandler(), eventLoop: eventLoop),
            connectionIDLength: Int(QUICConnectionID.randomIDLength),
            connectionLimits: .perHandler(newConnectionRateLimit: 2)
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        let accepted1 = QUICConnectionID.random(using: &rng)
        let accepted2 = QUICConnectionID.random(using: &rng)
        let dropped = QUICConnectionID.random(using: &rng)

        // Fired back-to-back, well within the same second: the burst capacity (2, equal to the
        // configured rate) covers the first two, the third exceeds it.
        try self.fireInitial(accepted1, on: channel, using: &rng)
        try self.fireInitial(accepted2, on: channel, using: &rng)
        try self.fireInitial(dropped, on: channel, using: &rng)

        #expect(try self.isRoutable(accepted1, on: channel))
        #expect(try self.isRoutable(accepted2, on: channel))
        #expect(try !self.isRoutable(dropped, on: channel))
    }

    /// Like `makeHandler`, but exposes each accepted connection's channel via
    /// `onConnectionAccepted`, for tests that need to close a connection or complete its
    /// handshake to observe a freed admission slot.
    @available(anyAppleOS 27, *)
    private static func makeHandlerWithConnectionAccess(
        channel: EmbeddedChannel,
        channelHandler: NIOLoopBound<MockChannelHandler>,
        connectionIDLength: Int,
        connectionLimits: QUICConnectionLimits,
        onConnectionAccepted: @escaping @Sendable (any Channel) -> Void
    ) -> QUICHandler<QUICStreamChannels> {
        QUICHandler(
            channel: channel,
            quicConfiguration: .forServer(
                serverName: "quic-test.local",
                authenticationConfiguration: .rawPublicKeys(
                    publicKeyFilePath: TestResources.testPublicKeyPath,
                    privateKeyFilePath: TestResources.testPrivateKeyPath
                ),
                applicationProtocols: []
            ),
            connectionLimits: connectionLimits,
            asyncVerifier: nil,
            authenticator: nil,
            logger: Logger(label: "Test"),
            inboundConnectionInitializer: { channel, _ in
                onConnectionAccepted(channel)
                return channel.eventLoop.makeSucceededVoidFuture()
            },
            inboundStreamInitializer: { channel in
                do {
                    try channel.pipeline.syncOperations.addHandler(channelHandler.value)
                    return channel.eventLoop.makeSucceededVoidFuture()
                } catch {
                    return channel.eventLoop.makeFailedFuture(error)
                }
            },
            noMoreConnections: {},
            connectionIDGenerator: QUICConnectionID.RandomGenerator(
                connectionIDLength: connectionIDLength
            ),
            statelessResetTokenGenerator: .defaultWithUserProvidedKey(Self.statelessResetKey)
        )
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenActiveConnectionLimitReached_acceptsNewConnectionAfterOneCloses() throws {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)

        let acceptedChannels = NIOLockedValueBox<[any Channel]>([])
        let handler = Self.makeHandlerWithConnectionAccess(
            channel: channel,
            channelHandler: NIOLoopBound(MockChannelHandler(), eventLoop: eventLoop),
            connectionIDLength: Int(QUICConnectionID.randomIDLength),
            connectionLimits: .perHandler(activeLimit: 1),
            onConnectionAccepted: { channel in acceptedChannels.withLockedValue { $0.append(channel) } }
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        let accepted1 = QUICConnectionID.random(using: &rng)
        let dropped = QUICConnectionID.random(using: &rng)
        let accepted2 = QUICConnectionID.random(using: &rng)

        try self.fireInitial(accepted1, on: channel, using: &rng)
        try self.fireInitial(dropped, on: channel, using: &rng)
        #expect(try self.isRoutable(accepted1, on: channel))
        #expect(try !self.isRoutable(dropped, on: channel))

        // Close the first connection, freeing its active slot.
        let firstAcceptedChannel = try #require(acceptedChannels.withLockedValue { $0 }.first)
        let closeFuture = firstAcceptedChannel.close()
        // Teardown (including releasing the admission slot) completes on the next loop tick.
        eventLoop.run()
        try closeFuture.wait()

        try self.fireInitial(accepted2, on: channel, using: &rng)
        #expect(try self.isRoutable(accepted2, on: channel))
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenHandshakeLimitReached_acceptsNewConnectionAfterHandshakeCompletes() throws {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)

        let acceptedChannels = NIOLockedValueBox<[any Channel]>([])
        let handler = Self.makeHandlerWithConnectionAccess(
            channel: channel,
            channelHandler: NIOLoopBound(MockChannelHandler(), eventLoop: eventLoop),
            connectionIDLength: Int(QUICConnectionID.randomIDLength),
            connectionLimits: .perHandler(activeLimit: 10, handshakeLimit: 1),
            onConnectionAccepted: { channel in acceptedChannels.withLockedValue { $0.append(channel) } }
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        let accepted1 = QUICConnectionID.random(using: &rng)
        let dropped = QUICConnectionID.random(using: &rng)
        let accepted2 = QUICConnectionID.random(using: &rng)

        try self.fireInitial(accepted1, on: channel, using: &rng)
        try self.fireInitial(dropped, on: channel, using: &rng)
        #expect(try self.isRoutable(accepted1, on: channel))
        #expect(try !self.isRoutable(dropped, on: channel))

        // Complete the first connection's handshake: it stays active, but frees its handshake
        // slot (the active limit of 10 has plenty of room regardless).
        let firstAcceptedChannel = try #require(acceptedChannels.withLockedValue { $0 }.first)
        let connectionChannel = try #require(firstAcceptedChannel as? QUICConnectionChannel<QUICStreamChannels>)
        connectionChannel.connectionView.handshakeCompleted(peerMaxDatagramFrameSize: 0)
        connectionChannel.connectionView.drainOutboundAndReconcileLifecycle()

        try self.fireInitial(accepted2, on: channel, using: &rng)
        #expect(try self.isRoutable(accepted2, on: channel))
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenNewConnectionRateLimitReached_acceptsNewConnectionAfterRateLimitRefills() throws {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)
        let handler = try Self.makeHandler(
            channel: channel,
            channelHandler: NIOLoopBound(MockChannelHandler(), eventLoop: eventLoop),
            connectionIDLength: Int(QUICConnectionID.randomIDLength),
            connectionLimits: .perHandler(newConnectionRateLimit: 5)
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        // Exhaust the burst capacity (5, equal to the configured rate).
        var accepted: [QUICConnectionID] = []
        for _ in 0..<5 {
            let id = QUICConnectionID.random(using: &rng)
            try self.fireInitial(id, on: channel, using: &rng)
            accepted.append(id)
        }
        let dropped = QUICConnectionID.random(using: &rng)
        try self.fireInitial(dropped, on: channel, using: &rng)

        for id in accepted {
            #expect(try self.isRoutable(id, on: channel))
        }
        #expect(try !self.isRoutable(dropped, on: channel))

        // One refill interval (1s / 5 = 200ms) later, a token is available again. The handler
        // reads time from the event loop, so advancing the embedded loop's clock is enough —
        // no real sleep needed.
        eventLoop.advanceTime(by: .milliseconds(200))

        let acceptedAfterRefill = QUICConnectionID.random(using: &rng)
        try self.fireInitial(acceptedAfterRefill, on: channel, using: &rng)
        #expect(try self.isRoutable(acceptedAfterRefill, on: channel))
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_withConsumer_whenActiveConnectionLimitReached_acceptsNewConnectionAfterOneCloses() throws
    {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)

        let acceptedChannels = NIOLockedValueBox<[any Channel]>([])
        let handler = QUICHandler<IdleConsumer>(
            channel: channel,
            quicConfiguration: .forServer(
                serverName: "quic-test.local",
                authenticationConfiguration: .rawPublicKeys(
                    publicKeyFilePath: TestResources.testPublicKeyPath,
                    privateKeyFilePath: TestResources.testPrivateKeyPath
                ),
                applicationProtocols: []
            ),
            connectionLimits: .perHandler(activeLimit: 1),
            asyncVerifier: nil,
            authenticator: nil,
            logger: Logger(label: "Test"),
            connectionIDGenerator: QUICConnectionID.RandomGenerator(
                connectionIDLength: Int(QUICConnectionID.randomIDLength)
            ),
            statelessResetTokenGenerator: .defaultWithUserProvidedKey(Self.statelessResetKey)
        ) { connection in
            acceptedChannels.withLockedValue { $0.append(connection.channel) }
            return IdleConsumer()
        }
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        let accepted1 = QUICConnectionID.random(using: &rng)
        let dropped = QUICConnectionID.random(using: &rng)
        let accepted2 = QUICConnectionID.random(using: &rng)

        try self.fireInitial(accepted1, on: channel, using: &rng)
        try self.fireInitial(dropped, on: channel, using: &rng)
        #expect(try self.isRoutable(accepted1, on: channel))
        #expect(try !self.isRoutable(dropped, on: channel))

        // Close the first connection, freeing its active slot.
        let firstAcceptedChannel = try #require(acceptedChannels.withLockedValue { $0 }.first)
        let closeFuture = firstAcceptedChannel.close()
        // Teardown (including releasing the admission slot) completes on the next loop tick.
        eventLoop.run()
        try closeFuture.wait()

        try self.fireInitial(accepted2, on: channel, using: &rng)
        #expect(try self.isRoutable(accepted2, on: channel))
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelRead_whenConnectionCreationFails_releasesItsAdmissionSlots() throws {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        // The server reads its key files for every new connection, so while they're missing,
        // creating a connection fails after it has already been admitted.
        let keyDirectory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: keyDirectory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: keyDirectory) }
        let publicKeyPath = keyDirectory.appendingPathComponent("publicKey.der").path
        let privateKeyPath = keyDirectory.appendingPathComponent("privateKey.der").path

        let eventLoop = EmbeddedEventLoop()
        let channel = EmbeddedChannel(loop: eventLoop)
        channel.localAddress = try SocketAddress(ipAddress: "127.0.0.0", port: 1234)
        let handler = try Self.makeHandler(
            channel: channel,
            channelHandler: NIOLoopBound(MockChannelHandler(), eventLoop: eventLoop),
            connectionIDLength: Int(QUICConnectionID.randomIDLength),
            publicKeyPath: publicKeyPath,
            privateKeyPath: privateKeyPath,
            // Both limits at 1, so leaking either slot drops the next connection.
            connectionLimits: .perHandler(activeLimit: 1, handshakeLimit: 1)
        )
        try channel.pipeline.syncOperations.addHandler(handler)
        defer { _ = try? channel.finish() }

        let failed = QUICConnectionID.random(using: &rng)
        try self.fireInitial(failed, on: channel, using: &rng)
        #expect(try !self.isRoutable(failed, on: channel))

        try FileManager.default.copyItem(atPath: TestResources.testPublicKeyPath, toPath: publicKeyPath)
        try FileManager.default.copyItem(atPath: TestResources.testPrivateKeyPath, toPath: privateKeyPath)

        let accepted = QUICConnectionID.random(using: &rng)
        try self.fireInitial(accepted, on: channel, using: &rng)
        #expect(try self.isRoutable(accepted, on: channel))
    }
}

/// A consumer for connections whose streams a test never touches.
@available(anyAppleOS 27, *)
private struct IdleConsumer: QUICStreamConsumer {
    typealias StreamState = Void

    func makeStreamState(_ stream: inout QUICStream<Self>) {}

    func processStreams(_ streams: inout QUICStreamIterator<Self>) {}
}

/// Records errors fired down the pipeline.
private final class ErrorRecordingHandler: ChannelInboundHandler {
    typealias InboundIn = Any

    var errors: [any Error] = []

    func errorCaught(context: ChannelHandlerContext, error: any Error) {
        self.errors.append(error)
    }
}
