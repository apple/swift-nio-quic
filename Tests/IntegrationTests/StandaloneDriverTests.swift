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

import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
import Testing

@testable import NIOQUIC

@Suite(.timeLimit(.minutes(1)))
struct StandaloneDriverTests {
    enum Closer: CaseIterable, CustomTestStringConvertible {
        case client
        case server

        var testDescription: String {
            switch self {
            case .client: return "closed by the client"
            case .server: return "closed by the server"
            }
        }
    }

    /// Nothing keeps a closed connection's driver alive: not its stream table, its timer, its
    /// wake-up or its channel.
    @available(anyAppleOS 27, *)
    @Test(arguments: Closer.allCases)
    func aClosedConnectionIsReleased(closer: Closer) async throws {
        let clientReleased = makePromise(of: Void.self, timeout: .seconds(10))
        let serverReleased = makePromise(of: Void.self, timeout: .seconds(10))
        let serverConnection = NIOLockedValueBox<QUICStreamConnection<EchoConsumer>?>(nil)

        try await withConsumerPair(
            drivers: DriverPairing(client: .standalone, server: .standalone),
            client: RecordConsumer(recording: StreamRecording()),
            server: EchoConsumer(),
            onServerConnection: { connection in serverConnection.withLockedValue { $0 = connection } }
        ) { pair in
            // Both tables run a stream before the close.
            _ = try await pair.openClientStream(writing: ByteBuffer(string: "GET"), fin: true)

            let server = try #require(serverConnection.withLockedValue { $0.take() })
            try await Self.onRelease(of: pair.clientConnection.channel, RecordConsumer.self, succeed: clientReleased)
            try await Self.onRelease(of: server.channel, EchoConsumer.self, succeed: serverReleased)

            switch closer {
            case .client:
                try await pair.clientConnection.channel.close()
            case .server:
                try await server.channel.close()
            }
        }

        try await clientReleased.futureResult.get()
        try await serverReleased.futureResult.get()
    }

    /// Succeeds `promise` once the driver behind `channel` is released.
    @available(anyAppleOS 27, *)
    private static func onRelease<Consumer: QUICStreamConsumer>(
        of channel: any Channel,
        _ consumer: Consumer.Type,
        succeed promise: EventLoopPromise<Void>
    ) async throws {
        try await channel.eventLoop.submit {
            let connectionChannel = try #require(channel as? QUICConnectionChannel<Consumer>)
            let driver = try #require(connectionChannel._forTesting_standaloneDriver)
            driver._forTesting_onDeinit = { promise.succeed() }
        }.get()
    }

    @available(anyAppleOS 27, *)
    @Test
    func standaloneServesOnlyStreamTableConnectionsWithoutRetryOrQlog() {
        let configuration = QUICConfiguration.forClient(
            verificationConfiguration: .x509Certificates(trustRootsFilePath: nil),
            applicationProtocols: []
        )
        #expect(QUICConnectionDriver.standalone.resolved(for: configuration, usesStreamTable: true) == .standalone)
        #expect(QUICConnectionDriver.standalone.resolved(for: configuration, usesStreamTable: false) == .swiftNetwork)
        #expect(QUICConnectionDriver.swiftNetwork.resolved(for: configuration, usesStreamTable: true) == .swiftNetwork)

        var retry = configuration
        retry.sendRetry = true
        #expect(QUICConnectionDriver.standalone.resolved(for: retry, usesStreamTable: true) == .swiftNetwork)

        var qlog = configuration
        qlog.qLogConfiguration = QLogConfiguration(path: "/tmp")
        #expect(QUICConnectionDriver.standalone.resolved(for: qlog, usesStreamTable: true) == .swiftNetwork)
    }
}

#endif  // DEBUG
