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
import NIOCore
import NIOEmbedded
import NIOQUICHelpers
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork
import Synchronization
import Testing

@testable import NIOQUIC

#if canImport(Glibc)
import Glibc
#elseif canImport(Android)
import Android
#elseif canImport(Musl)
import Musl
#endif

struct QUICConnectionPathTests {
    /// Runs `body` with a new path.
    ///
    /// The path registers as it's created. Nothing above it releases it, as a QUIC instance would,
    /// so this unregisters it afterwards: its event manager traps on deinit otherwise.
    @available(anyAppleOS 27, *)
    private func withPath(
        isValidated: Bool = false,
        remoteAddress: SocketAddress = try! SocketAddress(ipAddress: "127.0.0.1", port: 9000),
        _ body: (QUICConnectionPath<QUICStreamChannels>) throws -> Void
    ) rethrows {
        let eventLoop = EmbeddedEventLoop()
        let callouts = QUICCallouts()
        let context = NetworkContext(
            identifier: "test-context",
            externalScheduler: EventLoopBackedScheduler(eventLoop: eventLoop, callouts: callouts)
        )
        let path = QUICConnectionPath<QUICStreamChannels>(
            role: .server,
            remoteAddress: remoteAddress,
            context: context,
            framePool: .makePool(forGSO: false),
            isValidated: isValidated,
            maxSegments: 1,
            bufferPoolCapacity: 8,
            logger: Logger(label: "test")
        )
        defer {
            callouts.enter(as: path) { eventContext in
                path.teardown(in: &eventContext)
            }
        }
        try body(path)
    }

    @available(anyAppleOS 27, *)
    @Test
    func freshPathHasNoQueuedData() {
        self.withPath { path in
            #expect(!path.hasQueuedInboundPackets)
            #expect(!path.hasQueuedOutboundData)
        }
    }

    @available(anyAppleOS 27, *)
    @Test
    func enqueueInboundPacketTracksQueue() {
        self.withPath { path in
            path.enqueueInboundPacket(ByteBuffer(repeating: 0xAA, count: 100))
            #expect(path.hasQueuedInboundPackets)
        }
    }

    @available(anyAppleOS 27, *)
    @Test
    func drainInboundFramesEmptiesQueue() {
        self.withPath { path in
            path.enqueueInboundPacket(ByteBuffer(repeating: 0xAA, count: 50))
            var drained = path.drainInboundFrames(maximumDatagramCount: 10)
            if drained == nil {
                Issue.record("Expected non-nil drained frames")
            } else {
                drained!.finalizeAllFramesAsFailed()
            }
            #expect(!path.hasQueuedInboundPackets)
        }
    }

    @available(anyAppleOS 27, *)
    @Test
    func drainInboundFramesReturnsNilWhenEmpty() {
        self.withPath { path in
            let result = path.drainInboundFrames(maximumDatagramCount: 10)
            if result != nil {
                Issue.record("Expected nil when draining empty queue")
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test
    func idlePathDropsOutboundDatagrams() throws {
        try self.withPath { path in
            try path.sendDatagramsFromStack(maximumDatagramCount: 2, minimumDatagramSize: 100)
            #expect(!path.hasQueuedOutboundData)
        }
    }

    @available(anyAppleOS 27, *)
    @Test
    func detachedPathDropsInboundPackets() {
        self.withPath { path in
            path.detach()

            path.enqueueInboundPacket(ByteBuffer(repeating: 0xAA, count: 50))
            #expect(!path.hasQueuedInboundPackets)
        }
    }

    @available(anyAppleOS 27, *)
    @Test
    func unconnectedServerDropsPacketsFromNewAddresses() throws {
        let connection = try self.makeConnection(role: .server, isConnected: false)

        #expect(connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload)) == 0)
        #expect(connection.receivePacket(AddressedEnvelope(remoteAddress: Self.pathAddress, data: Self.payload)) == 50)
        #expect(connection._forTesting_getOtherPaths().isEmpty)
    }

    @available(anyAppleOS 27, *)
    @Test
    func clientDropsPacketsFromNewAddresses() throws {
        let connection = try self.makeConnection(role: .client)

        #expect(connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload)) == 0)
        #expect(connection._forTesting_getOtherPaths().isEmpty)
    }

    @available(anyAppleOS 27, *)
    @Test
    func clientMatchesIPv4MappedAddressToItsPath() throws {
        let connection = try self.makeConnection(
            role: .client,
            pathAddress: try SocketAddress(ipAddress: "192.0.2.1", port: 443)
        )

        // A dual-stack socket reports an IPv4 peer by its IPv4-mapped IPv6 address.
        let mappedPathAddress = try SocketAddress(ipAddress: "::ffff:192.0.2.1", port: 443)
        #expect(connection.receivePacket(AddressedEnvelope(remoteAddress: mappedPathAddress, data: Self.payload)) == 50)
        #expect(connection._forTesting_getActivePath().hasQueuedInboundPackets)

        let otherHost = try SocketAddress(ipAddress: "::ffff:192.0.2.2", port: 443)
        let otherPort = try SocketAddress(ipAddress: "::ffff:192.0.2.1", port: 444)
        #expect(connection.receivePacket(AddressedEnvelope(remoteAddress: otherHost, data: Self.payload)) == 0)
        #expect(connection.receivePacket(AddressedEnvelope(remoteAddress: otherPort, data: Self.payload)) == 0)
    }

    @available(anyAppleOS 27, *)
    @Test
    func serverSetsUpPathForNewAddress() throws {
        let connection = try self.makeConnection(role: .server)

        #expect(connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload)) == 50)
        try #require(connection._forTesting_getOtherPaths().map(\.remoteAddress) == [Self.newAddress])
        #expect(!connection._forTesting_getOtherPaths()[0].isValidated)
        #expect(connection._forTesting_getOtherPaths()[0].hasQueuedInboundPackets)
    }

    @available(anyAppleOS 27, *)
    @Test
    func addressesDifferingOnlyInIPv6FlowInfoShareAPath() throws {
        let connection = try self.makeConnection(role: .server)
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.ipv6Address(flowInfo: 1), data: Self.payload))
        let path = try #require(connection._forTesting_getOtherPaths().first)

        // SwiftNetwork tells paths apart by address and port only, so this is the same path.
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.ipv6Address(flowInfo: 2), data: Self.payload))
        #expect(connection._forTesting_getOtherPaths().count == 1)
        #expect(connection._forTesting_getOtherPaths().first === path)
    }

    @available(anyAppleOS 27, *)
    @Test
    func newPathIsNotPromotedBeforeValidation() throws {
        let connection = try self.makeConnection(role: .server)

        // SwiftNetwork announces the new path with 'pathChanged' while it is being attached, before the peer
        // proved that it receives packets at the new address.
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))
        #expect(connection._forTesting_getActivePath().remoteAddress == Self.pathAddress)
        #expect(connection._forTesting_getOtherPaths().map(\.remoteAddress) == [Self.newAddress])
    }

    @available(anyAppleOS 27, *)
    @Test func pathValidatedKeepsActivePath() throws {
        let connection = try self.makeConnection(role: .server)
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))

        // The peer may only have probed the path, without migrating to it (RFC 9000, Section 9.1).
        connection._forTesting_handlePathValidated(remote: Self.newAddress.toAddressEndpoint())
        #expect(connection._forTesting_getActivePath().remoteAddress == Self.pathAddress)
        #expect(connection._forTesting_getOtherPaths().map(\.remoteAddress) == [Self.newAddress])
    }

    @available(anyAppleOS 27, *)
    @Test func pathCurrentPromotesPath() throws {
        let connection = try self.makeConnection(role: .server)
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))

        connection._forTesting_handlePathValidated(remote: Self.newAddress.toAddressEndpoint())
        connection._forTesting_handlePathCurrent(remote: Self.newAddress.toAddressEndpoint(), isValidated: true)
        #expect(connection._forTesting_getActivePath().remoteAddress == Self.newAddress)
        #expect(connection.remoteAddress.value == Self.newAddress)
        #expect(connection._forTesting_getOtherPaths().map(\.remoteAddress) == [Self.pathAddress])
    }

    @available(anyAppleOS 27, *)
    @Test func pathCurrentPromotesUnvalidatedPath() throws {
        let connection = try self.makeConnection(role: .server)
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))

        // A server moves to the path of the peer's non-probing packets before validating it (RFC 9000, Section 9.3).
        connection._forTesting_handlePathCurrent(remote: Self.newAddress.toAddressEndpoint(), isValidated: false)
        #expect(connection._forTesting_getActivePath().remoteAddress == Self.newAddress)
        #expect(!connection._forTesting_getActivePath().isValidated)
        #expect(connection._forTesting_getOtherPaths().map(\.remoteAddress) == [Self.pathAddress])
    }

    @available(anyAppleOS 27, *)
    @Test func pathCurrentPromotesIPv4MappedPath() throws {
        // The IPv4-mapped addresses a dual-stack socket reports for an IPv4 peer.
        let pathAddress = try SocketAddress(ipAddress: "::ffff:192.0.2.1", port: 443)
        let newAddress = try SocketAddress(ipAddress: "::ffff:192.0.2.1", port: 444)
        let connection = try self.makeConnection(role: .server, pathAddress: pathAddress)
        connection.receivePacket(AddressedEnvelope(remoteAddress: newAddress, data: Self.payload))
        try #require(connection._forTesting_getOtherPaths().map(\.remoteAddress) == [newAddress])

        // SwiftNetwork names the path by the `Endpoint` it was attached with.
        connection._forTesting_handlePathValidated(remote: newAddress.toAddressEndpoint())
        connection._forTesting_handlePathCurrent(remote: newAddress.toAddressEndpoint(), isValidated: true)
        #expect(connection._forTesting_getActivePath().remoteAddress == newAddress)
    }

    @available(anyAppleOS 27, *)
    @Test func newAddressAtThePathLimitReplacesTheOldestUnvalidatedPath() throws {
        let connection = try self.makeConnection(role: .server)
        // With the first path, 19 more fill the connection up. The oldest of them is validated.
        let addresses = try (9001...9019).map { try SocketAddress(ipAddress: "127.0.0.1", port: $0) }
        for address in addresses {
            connection.receivePacket(AddressedEnvelope(remoteAddress: address, data: Self.payload))
        }
        connection._forTesting_handlePathValidated(remote: addresses[0].toAddressEndpoint())
        try #require(self.trackedPaths(connection).count == 20)
        let replacedPath = try #require(self.trackedPaths(connection).first { $0.remoteAddress == addresses[1] })

        let newAddress = try SocketAddress(ipAddress: "127.0.0.1", port: 9020)
        connection.receivePacket(AddressedEnvelope(remoteAddress: newAddress, data: Self.payload))
        let trackedAddresses = self.trackedPaths(connection).map(\.remoteAddress)
        #expect(trackedAddresses.count == 20)
        #expect(trackedAddresses.contains(newAddress))
        #expect(trackedAddresses.contains(addresses[0]))
        #expect(!trackedAddresses.contains(addresses[1]))
        replacedPath.enqueueInboundPacket(Self.payload)
        #expect(!replacedPath.hasQueuedInboundPackets)
        // SwiftNetwork is told about the replaced path, but only tears it down once the handshake is confirmed,
        // which it never is here. So SwiftNetwork still holds on to the path.
    }

    @available(anyAppleOS 27, *)
    @Test func newAddressAtThePathLimitReplacesTheOldestValidatedPathIfAllAreValidated() throws {
        let connection = try self.makeConnection(role: .server)
        // With the first path, 19 more fill the connection up, all of them validated.
        let addresses = try (9001...9019).map { try SocketAddress(ipAddress: "127.0.0.1", port: $0) }
        for address in addresses {
            connection.receivePacket(AddressedEnvelope(remoteAddress: address, data: Self.payload))
            connection._forTesting_handlePathValidated(remote: address.toAddressEndpoint())
        }
        try #require(self.trackedPaths(connection).count == 20)

        let newAddress = try SocketAddress(ipAddress: "127.0.0.1", port: 9020)
        connection.receivePacket(AddressedEnvelope(remoteAddress: newAddress, data: Self.payload))
        let trackedAddresses = self.trackedPaths(connection).map(\.remoteAddress)
        #expect(trackedAddresses.count == 20)
        #expect(trackedAddresses.contains(newAddress))
        #expect(!trackedAddresses.contains(addresses[0]))
        // The active path is never dropped.
        #expect(connection._forTesting_getActivePath().remoteAddress == Self.pathAddress)
    }

    @available(anyAppleOS 27, *)
    @Test
    func closingTheConnectionReleasesItsPaths() throws {
        var firstPath: QUICConnectionPath<QUICStreamChannels>
        var newPath: QUICConnectionPath<QUICStreamChannels>
        do {
            let connection = try self.makeConnection(role: .server)
            connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))
            firstPath = connection._forTesting_getActivePath()
            newPath = try #require(connection._forTesting_getOtherPaths().first)
            _ = connection.close(sendApplicationClose: false, errorCode: 0, reason: "")
        }

        // The connection is gone: nothing but this test holds on to its paths, SwiftNetwork included.
        let isFirstPathReleased = isKnownUniquelyReferenced(&firstPath)
        let isNewPathReleased = isKnownUniquelyReferenced(&newPath)
        #expect(isFirstPathReleased)
        #expect(isNewPathReleased)
    }

    @available(anyAppleOS 27, *)
    @Test
    func swiftNetworkDetachingRemovesOnlyNonActivePaths() throws {
        let connection = try self.makeConnection(role: .server)
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))
        try #require(connection._forTesting_getOtherPaths().count == 1)

        // The active path keeps flushing its last packets.
        try connection._forTesting_getActivePath().detachFromStack()
        try #require(connection._forTesting_getOtherPaths().count == 1)
        #expect(connection._forTesting_getActivePath().remoteAddress == Self.pathAddress)

        try connection._forTesting_getOtherPaths()[0].detachFromStack()
        #expect(connection._forTesting_getOtherPaths().isEmpty)
    }

    @available(anyAppleOS 27, *)
    @Test
    func swiftNetworkDetachingFlushesQueuedPacketsBeforeRemovingPath() throws {
        let connection = try self.makeConnection(role: .server)
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))
        let path = try #require(connection._forTesting_getOtherPaths().first)
        // The last packet SwiftNetwork sends on the path, e.g. a CONNECTION_CLOSE.
        try path.sendDatagramsFromStack(maximumDatagramCount: 1, minimumDatagramSize: 100)

        try path.detachFromStack()
        #expect(connection._forTesting_getOtherPaths().map(\.remoteAddress) == [Self.newAddress])

        let transport = RecordingTransport()
        connection.drainPacketsToSend(to: transport)
        #expect(self.writtenAddresses(transport) == [Self.newAddress])
        #expect(connection._forTesting_getOtherPaths().isEmpty)
    }

    @available(anyAppleOS 27, *)
    @Test
    func receivePacketsCompleteFeedsEveryPath() throws {
        let connection = try self.makeConnection(role: .server)
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.pathAddress, data: Self.payload))
        try #require(connection._forTesting_getOtherPaths().count == 1)
        try #require(connection._forTesting_getActivePath().hasQueuedInboundPackets)
        try #require(connection._forTesting_getOtherPaths()[0].hasQueuedInboundPackets)

        connection.receivePacketsComplete()
        #expect(!connection._forTesting_getActivePath().hasQueuedInboundPackets)
        #expect(!connection._forTesting_getOtherPaths()[0].hasQueuedInboundPackets)
    }

    @available(anyAppleOS 27, *)
    @Test
    func drainPacketsToSendDrainsEveryPathActiveFirst() throws {
        let connection = try self.makeConnection(role: .server)
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))
        try #require(connection._forTesting_getOtherPaths().count == 1)
        for path in [connection._forTesting_getOtherPaths()[0], connection._forTesting_getActivePath()] {
            try path.sendDatagramsFromStack(maximumDatagramCount: 1, minimumDatagramSize: 100)
        }

        let transport = RecordingTransport()
        connection.drainPacketsToSend(to: transport)
        #expect(self.writtenAddresses(transport) == [Self.pathAddress, Self.newAddress])
    }

    @available(anyAppleOS 27, *)
    @Test
    func connectionRemembersOnlyTheMostRecentRetiredConnectionIDs() throws {
        let connection = try self.makeConnection(role: .server)
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let retiredIDs = (0..<17).map { _ in QUICConnectionID.random(using: &rng) }

        for retiredID in retiredIDs {
            connection._forTesting_addRetiredSCID(retiredID)
        }
        // Twice the 8 connection IDs a connection hands out at most.
        #expect(connection._forTesting_getRetiredSCIDs() == Array(retiredIDs.suffix(16)))
    }

    @available(anyAppleOS 27, *)
    @Test func pathCurrentOfActivePathFiresNoEvent() throws {
        let newPath = QUICPathUpdateEvent(remoteAddress: Self.newAddress, isValidated: false)
        let recorder = QUICPathUpdateEventRecorder()
        let connection = try self.makeLiveConnection(role: .server) { $0.pipeline.addHandler(recorder) }

        // Introduce a new path.
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))

        // Fire pathCurrent on the new path.
        connection._forTesting_handlePathCurrent(remote: Self.newAddress.toAddressEndpoint(), isValidated: false)
        #expect(recorder.events == [newPath])

        // Fire pathCurrent on the new path, again. This should not give a new event.
        connection._forTesting_handlePathCurrent(remote: Self.newAddress.toAddressEndpoint(), isValidated: false)
        #expect(recorder.events == [newPath])
    }

    @available(anyAppleOS 27, *)
    @Test func pathValidationOfActivePathEmitsExpectedEvents() throws {
        let newPath = QUICPathUpdateEvent(remoteAddress: Self.newAddress, isValidated: false)
        let validatedNewPath = QUICPathUpdateEvent(remoteAddress: Self.newAddress, isValidated: true)
        let recorder = QUICPathUpdateEventRecorder()
        let connection = try self.makeLiveConnection(role: .server) { $0.pipeline.addHandler(recorder) }

        // Introduce a new path.
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))

        // Fire pathCurrent on the new path.
        connection._forTesting_handlePathCurrent(remote: Self.newAddress.toAddressEndpoint(), isValidated: false)
        #expect(recorder.events == [newPath])

        // Fire pathValidated on the new path.
        connection._forTesting_handlePathValidated(remote: Self.newAddress.toAddressEndpoint())
        #expect(recorder.events == [newPath, validatedNewPath])

        // Fire pathValidated on the new path again, but no new event arrives.
        connection._forTesting_handlePathValidated(remote: Self.newAddress.toAddressEndpoint())
        #expect(recorder.events == [newPath, validatedNewPath])
    }

    @available(anyAppleOS 27, *)
    @Test func pathValidationOfNonActivePathEmitsNoEvent() throws {
        let newPath = QUICPathUpdateEvent(remoteAddress: Self.newAddress, isValidated: false)
        let oldPath = QUICPathUpdateEvent(remoteAddress: Self.pathAddress, isValidated: true)
        let recorder = QUICPathUpdateEventRecorder()
        let connection = try self.makeLiveConnection(role: .server) { $0.pipeline.addHandler(recorder) }

        // Introduce a new path.
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.newAddress, data: Self.payload))

        // Fire pathCurrent on the new path.
        connection._forTesting_handlePathCurrent(remote: Self.newAddress.toAddressEndpoint(), isValidated: false)
        #expect(recorder.events == [newPath])

        // Go back to old path.
        connection.receivePacket(AddressedEnvelope(remoteAddress: Self.pathAddress, data: Self.payload))

        // Fire pathCurrent on the old path, this is the initial path and it is considered validated.
        connection._forTesting_handlePathCurrent(remote: Self.pathAddress.toAddressEndpoint(), isValidated: true)
        #expect(recorder.events == [newPath, oldPath])

        // Fire pathValidated on the new path, but there is no new event.
        connection._forTesting_handlePathValidated(remote: Self.newAddress.toAddressEndpoint())
        #expect(recorder.events == [newPath, oldPath])
    }

    // MARK: Helpers

    /// Every path `connection` tracks, the active one first.
    @available(anyAppleOS 27, *)
    private func trackedPaths(
        _ connection: SwiftNetworkQUICConnection<QUICStreamChannels>
    ) -> [QUICConnectionPath<QUICStreamChannels>] {
        [connection._forTesting_getActivePath()] + connection._forTesting_getOtherPaths()
    }

    /// Where the datagrams written to `transport` went, in order. Flushes and reads show up as `nil`.
    private func writtenAddresses(_ transport: RecordingTransport) -> [SocketAddress?] {
        transport.events.map { event in
            switch event {
            case .wrote(let envelope):
                envelope.remoteAddress
            case .flushed, .read:
                nil
            }
        }
    }

    private static let pathAddress = try! SocketAddress(ipAddress: "127.0.0.1", port: 9000)
    private static let newAddress = try! SocketAddress(ipAddress: "127.0.0.1", port: 9001)
    private static let payload = ByteBuffer(repeating: 0xAA, count: 50)

    /// `[::1]:9001` with the given IPv6 flow information.
    private static func ipv6Address(flowInfo: UInt32) -> SocketAddress {
        var address = sockaddr_in6()
        address.sin6_family = sa_family_t(AF_INET6)
        address.sin6_port = in_port_t(9001).bigEndian
        address.sin6_addr = in6addr_loopback
        address.sin6_flowinfo = flowInfo
        return SocketAddress(address, host: "::1")
    }

    /// A connection whose only path leads to `pathAddress`.
    @available(anyAppleOS 27, *)
    private func makeConnection(
        role: Role,
        isConnected: Bool = true,
        pathAddress: SocketAddress = Self.pathAddress,
        eventLoop: EmbeddedEventLoop = EmbeddedEventLoop()
    ) throws -> SwiftNetworkQUICConnection<QUICStreamChannels> {
        var rng: any RandomNumberGenerator = SystemRandomNumberGenerator()
        let publicKeyPath = Bundle.module.url(forResource: "publicKey", withExtension: "der")!.path
        let localAddress = try SocketAddress(ipAddress: "127.0.0.1", port: 4433)
        let connection: SwiftNetworkQUICConnection<QUICStreamChannels>
        switch role {
        case .client:
            connection = try .client(
                configuration: .forClient(
                    verificationConfiguration: .rawPublicKeys(publicKeyFilePath: publicKeyPath),
                    applicationProtocols: []
                ),
                sourceConnectionID: .random(using: &rng),
                statelessResetTokenGenerator: .defaultWithAutoGeneratedKey,
                serverName: "quic-test.local",
                asyncVerifier: nil,
                localAddress: localAddress,
                remoteAddress: pathAddress,
                eventLoop: eventLoop,
                logger: Logger(label: "test")
            )
        case .server:
            connection = try .server(
                configuration: .forServer(
                    serverName: "quic-test.local",
                    authenticationConfiguration: .rawPublicKeys(
                        publicKeyFilePath: publicKeyPath,
                        privateKeyFilePath: Bundle.module.url(forResource: "privateKey", withExtension: "der")!.path
                    ),
                    applicationProtocols: []
                ),
                sourceConnectionID: .random(using: &rng),
                statelessResetTokenGenerator: .defaultWithAutoGeneratedKey,
                authenticator: nil,
                localAddress: localAddress,
                remoteAddress: pathAddress,
                logger: Logger(label: "test"),
                eventLoop: eventLoop
            )
        }
        if isConnected {
            connection._forTesting_markConnected()
        }
        return connection
    }

    /// A connected connection whose only path leads to `pathAddress`, driving a connection channel
    /// whose pipeline `initializer` sets up.
    @available(anyAppleOS 27, *)
    private func makeLiveConnection(
        role: Role,
        pathAddress: SocketAddress = Self.pathAddress,
        initializer: (any Channel) -> EventLoopFuture<Void>
    ) throws -> SwiftNetworkQUICConnection<QUICStreamChannels> {
        let eventLoop = EmbeddedEventLoop()
        let connection = try self.makeConnection(
            role: role,
            isConnected: true,
            pathAddress: pathAddress,
            eventLoop: eventLoop
        )
        // Constructing the channel wires it into the connection, which reports to it.
        let channel = QUICConnectionChannel<QUICStreamChannels>(
            udpChannel: EmbeddedChannel(loop: eventLoop),
            connection: .live(connection),
            registrar: .test(RecordingRegistrar()),
            transport: .test(RecordingTransport()),
            isServer: role == .server,
            table: nil
        )
        let promise = eventLoop.makePromise(of: Void.self)
        channel.transportView.initialize(readyPromise: promise, handshakePromise: nil, initializer: initializer)
        try promise.futureResult.wait()
        return connection
    }

    /// Records the active path events `ConnectionView` fires into the channel's pipeline.
    @available(anyAppleOS 27, *)
    final class QUICPathUpdateEventRecorder: ChannelInboundHandler, Sendable {
        typealias InboundIn = Any

        // Only store the path update events, we can't smuggle a non-Sendable Any out via Mutex.
        private let _events: Mutex<[QUICPathUpdateEvent]> = Mutex([])
        var events: [QUICPathUpdateEvent] { self._events.withLock { $0 } }

        func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
            if let event = event as? QUICPathUpdateEvent {
                self._events.withLock { $0.append(event) }
            }
        }
    }
}

@available(anyAppleOS 27, *)
extension QUICConnectionPath where Consumer: ~Copyable {
    /// Gets datagrams to send and sends them back, the way the stack does: with the event context
    /// held, which this fabricates by entering as the path.
    fileprivate func sendDatagramsFromStack(maximumDatagramCount: Int, minimumDatagramSize: Int) throws {
        try self.fromExternal { eventContext throws(NetworkError) in
            if let datagrams = try self.getDatagramsToSend(
                maximumDatagramCount: maximumDatagramCount,
                minimumDatagramSize: minimumDatagramSize,
                for: InstanceIdentifier(),
                in: &eventContext
            ) {
                try self.sendDatagrams(datagrams, from: InstanceIdentifier(), in: &eventContext)
            }
        }
    }

    /// Detaches the path the way the stack does, with the event context held.
    fileprivate func detachFromStack() throws {
        try self.fromExternal { eventContext throws(NetworkError) in
            try self.detach(for: InstanceIdentifier(), in: &eventContext)
        }
    }
}
