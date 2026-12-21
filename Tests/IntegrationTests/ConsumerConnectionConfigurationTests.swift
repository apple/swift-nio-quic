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

import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
import Testing

@testable import NIOQUIC

/// `QUICConfiguration` settings on connections that serve a stream consumer, on every pairing of
/// drivers.
@Suite(.timeLimit(.minutes(1)))
struct ConsumerConnectionConfigurationTests {
    /// Keep-alives from the client keep a connection open past its idle timeout.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func keepalivesHoldAnIdleConnectionOpen(drivers: DriverPairing) async throws {
        try await withKnownIssue("The standalone driver sets no keep-alive interval yet (PR 1.5)") {
            try await Self.keepalivesHoldAnIdleConnectionOpen(drivers: drivers)
        } when: {
            drivers.client == .standalone
        }
    }

    @available(anyAppleOS 27, *)
    private static func keepalivesHoldAnIdleConnectionOpen(drivers: DriverPairing) async throws {
        let recording = StreamRecording()

        try await withConsumerPair(
            maxIdleTimeout: .seconds(3),
            drivers: drivers,
            // Whole seconds: the SwiftNetwork stack takes keep-alive intervals in seconds.
            configureClient: { $0.keepAliveInterval = .seconds(1) },
            client: RecordConsumer(recording: recording),
            server: EchoConsumer(failures: NIOLockedValueBox([]))
        ) { pair in
            // Idle for longer than the idle timeout.
            try await Task.sleep(for: .seconds(5))
            #expect(pair.clientConnection.channel.isActive)

            // The connection still carries streams.
            _ = try await pair.openClientStream(writing: ByteBuffer(string: "ping"), fin: true)
            let visits = await recording.visits(until: { visit in
                if case .endOfStream = visit.readOutcome { return true }
                return false
            })
            #expect(visits.last.map { String(buffer: $0.bytesReadSoFar) } == "ping")
        }
    }

    /// A client that starts with a version no one speaks gets Version Negotiation and connects in
    /// QUIC version 1.
    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func aClientForcingVersionNegotiationConnects(drivers: DriverPairing) async throws {
        let recording = StreamRecording()

        try await withConsumerPair(
            drivers: drivers,
            configureClient: { $0.forceVersionNegotiation = true },
            client: RecordConsumer(recording: recording),
            server: EchoConsumer(failures: NIOLockedValueBox([]))
        ) { pair in
            _ = try await pair.openClientStream(writing: ByteBuffer(string: "ping"), fin: true)
            let visits = await recording.visits(until: { visit in
                if case .endOfStream = visit.readOutcome { return true }
                return false
            })
            #expect(visits.last.map { String(buffer: $0.bytesReadSoFar) } == "ping")
        }
    }
}
