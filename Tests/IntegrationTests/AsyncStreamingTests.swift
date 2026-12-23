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
import NIOPosix
import NIOQUICHelpers
import Testing

@testable import NIOQUIC

@Suite(.timeLimit(.minutes(5)))
struct AsyncStreamingTests {

    // MARK: - async-wrapper body transfer

    @available(anyAppleOS 27, *)
    private func runAsyncBodyTransfer(
        totalBytes: Int,
        chunkSize: Int,
        sourceLocation: SourceLocation = #_sourceLocation
    ) async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup(numberOfThreads: 2)
        do {
            let (clientChannel, serverChannel, serverMux, clientMux) = try await makeClientAndServerPair(
                testMode: .network(eventLoopGroup: eventLoopGroup, host: "127.0.0.1"),
                initialMaxData: max(100_000_000, totalBytes * 2),
                initialMaxStreamDataBidi: max(10_000_000, totalBytes * 2)
            )

            let connection = try await clientMux.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            let chunk = ByteBuffer(repeating: 0x61, count: chunkSize)

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMux.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await _ in inbound {}  // drain request
                                var remaining = totalBytes
                                while remaining > 0 {
                                    let n = min(chunkSize, remaining)
                                    try await outbound.write(chunk.getSlice(at: 0, length: n)!)
                                    remaining -= n
                                }
                                outbound.finish()
                            }
                        }
                    }
                }

                let stream = try await connection.createBidirectionalStream { streamInitializer in
                    streamInitializer.channel.eventLoop.makeCompletedFuture {
                        try NIOAsyncChannel(
                            wrappingChannelSynchronously: streamInitializer.channel,
                            configuration: .init(
                                isOutboundHalfClosureEnabled: true,
                                inboundType: ByteBuffer.self,
                                outboundType: ByteBuffer.self
                            )
                        )
                    }
                }
                try await stream.executeThenClose { inbound, outbound in
                    try await outbound.write(.init(string: "GET /foo"))
                    outbound.finish()
                    var received = 0
                    for try await buf in inbound {
                        received += buf.readableBytes
                    }
                    #expect(received == totalBytes, sourceLocation: sourceLocation)
                }
                group.cancelAll()
            }

            try await clientChannel.close()
            try await serverChannel.close()
            try await eventLoopGroup.shutdownGracefully()
        } catch {
            try? await eventLoopGroup.shutdownGracefully()
            throw error
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncBody1Byte() async throws {
        try await self.runAsyncBodyTransfer(totalBytes: 1, chunkSize: 1)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncBody1KB() async throws {
        try await self.runAsyncBodyTransfer(totalBytes: 1_024, chunkSize: 1_024)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncBody16KB() async throws {
        try await self.runAsyncBodyTransfer(totalBytes: 16_384, chunkSize: 1_024)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncBody32KB() async throws {
        try await self.runAsyncBodyTransfer(totalBytes: 32_768, chunkSize: 1_024)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncBody48KB() async throws {
        try await self.runAsyncBodyTransfer(totalBytes: 49_152, chunkSize: 1_024)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncBody64KB() async throws {
        try await self.runAsyncBodyTransfer(totalBytes: 65_536, chunkSize: 1_024)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncBody1MB() async throws {
        try await self.runAsyncBodyTransfer(totalBytes: 1_048_576, chunkSize: 1_024)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncBodySustained5MB() async throws {
        try await self.runAsyncBodyTransfer(totalBytes: 5_242_880, chunkSize: 16_384)
    }

    // MARK: - async-wrapper concurrent streams

    @available(anyAppleOS 27, *)
    private static func sendOneRequest(
        connection: QUICConnection<Never>,
        responses: Counter
    ) async throws {
        let stream = try await connection.createBidirectionalStream { streamInitializer in
            streamInitializer.channel.eventLoop.makeCompletedFuture {
                try NIOAsyncChannel(
                    wrappingChannelSynchronously: streamInitializer.channel,
                    configuration: .init(
                        isOutboundHalfClosureEnabled: true,
                        inboundType: ByteBuffer.self,
                        outboundType: ByteBuffer.self
                    )
                )
            }
        }
        try await stream.executeThenClose { inbound, outbound in
            try await outbound.write(.init(string: "GET /foo"))
            outbound.finish()
            // Collect reponse parts.
            var accumulated = ByteBuffer()
            for try await buf in inbound {
                accumulated.writeImmutableBuffer(buf)
            }
            if accumulated == .init(string: "<b>Success</b>") {
                responses.increment()
            }
        }
    }

    @available(anyAppleOS 27, *)
    private func runAsyncConcurrentRequests(
        requestCount: Int,
        inFlight: Int,
        sourceLocation: SourceLocation = #_sourceLocation
    ) async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup(numberOfThreads: 2)
        do {
            let (clientChannel, serverChannel, serverMux, clientMux) = try await makeClientAndServerPair(
                testMode: .network(eventLoopGroup: eventLoopGroup, host: "127.0.0.1"),
                initialMaxStreamsBidi: max(inFlight * 2, 200)
            )

            let connection = try await clientMux.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )
            let responses = Counter()

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    await withThrowingTaskGroup(of: Void.self) { connGroup in
                        for await connection in serverMux.inboundConnections {
                            connGroup.addTask {
                                await withThrowingTaskGroup(of: Void.self) { streamGroup in
                                    for await stream in connection.inboundStreams {
                                        streamGroup.addTask {
                                            try await stream.executeThenClose { inbound, outbound in
                                                for try await _ in inbound {}
                                                try await outbound.write(.init(string: "<b>Success</b>"))
                                                outbound.finish()
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                try await withThrowingTaskGroup(of: Void.self) { reqGroup in
                    var issued = 0
                    for _ in 0..<min(inFlight, requestCount) {
                        reqGroup.addTask {
                            try await AsyncStreamingTests.sendOneRequest(
                                connection: connection,
                                responses: responses
                            )
                        }
                        issued += 1
                    }
                    while issued < requestCount {
                        try await reqGroup.next()
                        reqGroup.addTask {
                            try await AsyncStreamingTests.sendOneRequest(
                                connection: connection,
                                responses: responses
                            )
                        }
                        issued += 1
                    }
                    try await reqGroup.waitForAll()
                }
                group.cancelAll()
            }

            #expect(responses.load() == requestCount, sourceLocation: sourceLocation)

            try await clientChannel.close()
            try await serverChannel.close()
            try await eventLoopGroup.shutdownGracefully()
        } catch {
            try? await eventLoopGroup.shutdownGracefully()
            throw error
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncConcurrent100Sequential() async throws {
        try await self.runAsyncConcurrentRequests(requestCount: 100, inFlight: 1)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncConcurrent250Sequential() async throws {
        try await self.runAsyncConcurrentRequests(requestCount: 250, inFlight: 1)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncConcurrent100In10() async throws {
        try await self.runAsyncConcurrentRequests(requestCount: 100, inFlight: 10)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncConcurrent1000In100() async throws {
        try await self.runAsyncConcurrentRequests(requestCount: 1_000, inFlight: 100)
    }

    @available(anyAppleOS 27, *)
    @Test func testAsyncConcurrent1000In200() async throws {
        try await self.runAsyncConcurrentRequests(requestCount: 1_000, inFlight: 200)
    }

    // 4,200 client-initiated bidi streams reach stream ID 16,796 (> 16,383), crossing the 4-byte QUIC varint boundary.
    @available(anyAppleOS 27, *)
    @Test func testAsyncConcurrent4200In100() async throws {
        try await self.runAsyncConcurrentRequests(requestCount: 4_200, inFlight: 100)
    }
}
