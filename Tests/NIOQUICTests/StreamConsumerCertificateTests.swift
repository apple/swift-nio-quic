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

import Foundation
import Logging
import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
import NIOQUICHelpers
import Testing
import X509

@testable import NIOQUIC

/// The drivers of the client's and the server's connections in a test. A copy of the integration
/// tests' `DriverPairing`: the certificate fixtures are in this target.
@available(anyAppleOS 27, *)
struct DriverPairing: Hashable, Sendable, CustomTestStringConvertible {
    var client: QUICConnectionDriver
    var server: QUICConnectionDriver

    /// Every pairing to run a test on, the mixed ones included: they check that the drivers interoperate.
    static var all: [Self] {
        [
            Self(client: .swiftNetwork, server: .swiftNetwork),
            Self(client: .standalone, server: .standalone),
            Self(client: .swiftNetwork, server: .standalone),
            Self(client: .standalone, server: .swiftNetwork),
        ]
    }

    var testDescription: String {
        "client: \(self.client), server: \(self.server)"
    }
}

/// Echoes every stream back once it has been read to its end.
@available(anyAppleOS 27, *)
private struct EchoServer: QUICStreamConsumer {
    typealias StreamState = ByteBuffer

    func makeStreamState(_ stream: inout QUICStream<Self>) -> ByteBuffer {
        ByteBuffer()
    }

    mutating func processStreams(_ streams: inout QUICStreamIterator<Self>) {
        while var visit = streams.next() {
            if !visit.events.contains(.readable) {
                continue
            }
            visit.withStream { stream, buffer in
                reading: while true {
                    switch stream.read(into: &buffer) {
                    case .read:
                        ()
                    case .nothingAvailable:
                        break reading
                    case .endOfStream:
                        stream.write(buffer)
                        try? stream.flush(fin: true)
                        break reading
                    }
                }
            }
        }
    }
}

/// Reports each stream's whole response.
@available(anyAppleOS 27, *)
private struct ResponseCollector: QUICStreamConsumer {
    typealias StreamState = ByteBuffer

    let responses: AsyncStream<ByteBuffer>.Continuation

    func makeStreamState(_ stream: inout QUICStream<Self>) -> ByteBuffer {
        ByteBuffer()
    }

    mutating func processStreams(_ streams: inout QUICStreamIterator<Self>) {
        let responses = self.responses
        while var visit = streams.next() {
            if !visit.events.contains(.readable) {
                continue
            }
            visit.withStream { stream, buffer in
                reading: while true {
                    switch stream.read(into: &buffer) {
                    case .read:
                        ()
                    case .nothingAvailable:
                        break reading
                    case .endOfStream:
                        responses.yield(buffer)
                        break reading
                    }
                }
            }
        }
    }
}

/// X.509 authentication for connections that serve a stream consumer, on every pairing of drivers:
/// the server presents a chain, which the client verifies asynchronously through an ``AsyncVerifier``.
@Suite(.timeLimit(.minutes(1)))
struct StreamConsumerCertificateTests {
    /// What a test saw of the connections it made.
    @available(anyAppleOS 27, *)
    private final class Observed: Sendable {
        let serverDrivers = NIOLockedValueBox<[QUICConnectionDriver?]>([])
        let clientDrivers = NIOLockedValueBox<[QUICConnectionDriver?]>([])
    }

    @available(anyAppleOS 27, *)
    private static func serverChannel(
        certificates: TestCertificates,
        paths: TestCAFilePaths,
        driver: QUICConnectionDriver,
        observed: Observed
    ) async throws -> any Channel {
        let configuration = QUICConfiguration.forServer(
            serverName: certificates.leafName,
            authenticationConfiguration: .x509Certificates(
                certificateChainFilePath: paths.serverCertFilePath,
                privateKeyFilePath: paths.serverPrivateKeyFilePath
            ),
            applicationProtocols: ["echo"]
        )
        let authenticator = try Authenticator(
            certificates: [certificates.leafCert, certificates.intermediateCert],
            privateKey: certificates.leafKey
        )
        return try await DatagramBootstrap(group: MultiThreadedEventLoopGroup.singleton)
            .bind(host: "127.0.0.1", port: 0)
            .flatMapThrowing { channel in
                let handler = QUICHandler<EchoServer>(
                    channel: channel,
                    quicConfiguration: configuration,
                    asyncVerifier: nil,
                    authenticator: authenticator,
                    logger: Logger(label: "Server"),
                    makeConsumer: { connection in
                        let driver = (connection.channel as? QUICConnectionChannel<EchoServer>)?._forTesting_driver
                        observed.serverDrivers.withLockedValue { $0.append(driver) }
                        return EchoServer()
                    }
                )
                handler.connectionDriver = driver
                try channel.pipeline.syncOperations.addHandler(handler)
                return channel
            }
            .get()
    }

    /// Connects trusting only `trustRoot`, sends `request` and returns the response, or `nil` if the
    /// connection closed without one.
    ///
    /// - Parameter released: Succeeded once a standalone client driver is released.
    @available(anyAppleOS 27, *)
    private static func echo(
        _ request: String,
        to server: any Channel,
        serverName: String,
        trustRoot: Certificate,
        driver: QUICConnectionDriver,
        observed: Observed,
        released: EventLoopPromise<Void>? = nil
    ) async throws -> String? {
        let (responses, continuation) = AsyncStream<ByteBuffer>.makeStream()
        let configuration = QUICConfiguration.forClient(
            verificationConfiguration: .x509Certificates(trustRootsFilePath: nil),
            applicationProtocols: ["echo"]
        )
        let client = try await DatagramBootstrap(group: MultiThreadedEventLoopGroup.singleton)
            .bind(host: "127.0.0.1", port: 0)
            .flatMapThrowing { channel in
                let handler = QUICHandler<ResponseCollector>(
                    channel: channel,
                    quicConfiguration: configuration,
                    asyncVerifier: try AsyncVerifier(trustRoots: [trustRoot], eventLoop: channel.eventLoop),
                    authenticator: nil,
                    logger: Logger(label: "Client"),
                    makeConsumer: { connection in
                        let channel = connection.channel as? QUICConnectionChannel<ResponseCollector>
                        observed.clientDrivers.withLockedValue { $0.append(channel?._forTesting_driver) }
                        if let released {
                            channel?._forTesting_standaloneDriver?._forTesting_onDeinit = { released.succeed() }
                        }
                        return ResponseCollector(responses: continuation)
                    }
                )
                handler.connectionDriver = driver
                try channel.pipeline.syncOperations.addHandler(handler)
                return channel
            }
            .get()
        defer { client.close(promise: nil) }

        let connection = try await client.pipeline.handler(type: QUICHandler<ResponseCollector>.self)
            .flatMap { $0.createOutboundConnection(serverName: serverName, remoteAddress: server.localAddress!) }
            .get()
        // A failed handshake closes the connection channel: the response stream ends then.
        connection.channel.closeFuture.whenComplete { _ in continuation.finish() }
        _ = try await connection.withStreams { streams in
            let handle = try streams.open(.clientInitiatedBidirectional, state: ByteBuffer())
            try streams.withStream(handle: handle) { stream, _ in
                stream.write(ByteBuffer(string: request))
                try stream.flush(fin: true)
            }
        }.get()

        for await response in responses {
            return String(buffer: response)
        }
        return nil
    }

    @available(anyAppleOS 27, *)
    private static func expectDrivers(_ drivers: DriverPairing, observed: Observed) {
        let serverDrivers = observed.serverDrivers.withLockedValue { $0 }
        let clientDrivers = observed.clientDrivers.withLockedValue { $0 }
        #expect(!serverDrivers.isEmpty && serverDrivers.allSatisfy { $0 == drivers.server })
        #expect(clientDrivers == [drivers.client])
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func aVerifiedServerEchoes(drivers: DriverPairing) async throws {
        let certificates = try TestCertificates()
        // Each case writes its own files: the cases run in parallel.
        let paths = try certificates.writeToTemp(fileTag: "aVerifiedServerEchoes-\(UUID())")
        let observed = Observed()
        let server = try await Self.serverChannel(
            certificates: certificates,
            paths: paths,
            driver: drivers.server,
            observed: observed
        )

        let response = try await Self.echo(
            "ping",
            to: server,
            serverName: certificates.leafName,
            trustRoot: certificates.rootCert,
            driver: drivers.client,
            observed: observed
        )
        try await server.close()

        #expect(response == "ping")
        Self.expectDrivers(drivers, observed: observed)
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: DriverPairing.all)
    func aServerWithAnUntrustedChainIsRejected(drivers: DriverPairing) async throws {
        let certificates = try TestCertificates()
        let paths = try certificates.writeToTemp(fileTag: "aServerWithAnUntrustedChainIsRejected-\(UUID())")
        let otherRoot = try TestCertificates().rootCert
        let observed = Observed()
        let server = try await Self.serverChannel(
            certificates: certificates,
            paths: paths,
            driver: drivers.server,
            observed: observed
        )

        // The client's verifier rejects the chain, which fails the handshake with a TLS alert
        // (RFC 9001 Section 4.8), and so the connection attempt.
        let error = await #expect(throws: QUICConnectionError.self) {
            try await Self.echo(
                "ping",
                to: server,
                serverName: certificates.leafName,
                trustRoot: otherRoot,
                driver: drivers.client,
                observed: observed
            )
        }
        try await server.close()

        // A CRYPTO_ERROR (RFC 9000 Section 20.1), not some other failure such as a timeout.
        #expect(error?.isApplication == false)
        #expect(error.map { (0x100...0x1ff).contains($0.code) } == true, "\(String(describing: error))")
        Self.expectDrivers(drivers, observed: observed)
    }

    /// The verification's result arrives on another thread and asks the driver for a turn: nothing
    /// of that keeps the connection alive once it has failed and closed.
    @available(anyAppleOS 27, *)
    @Test
    func aConnectionWhoseVerificationFailedIsReleased() async throws {
        let certificates = try TestCertificates()
        let paths = try certificates.writeToTemp(fileTag: "aConnectionWhoseVerificationFailedIsReleased-\(UUID())")
        let observed = Observed()
        let released = MultiThreadedEventLoopGroup.singleton.any().makePromise(of: Void.self)
        let server = try await Self.serverChannel(
            certificates: certificates,
            paths: paths,
            driver: .standalone,
            observed: observed
        )

        await #expect(throws: QUICConnectionError.self) {
            try await Self.echo(
                "ping",
                to: server,
                serverName: certificates.leafName,
                trustRoot: try TestCertificates().rootCert,
                driver: .standalone,
                observed: observed,
                released: released
            )
        }
        try await server.close()

        try await released.futureResult.get()
    }
}

#endif  // DEBUG
