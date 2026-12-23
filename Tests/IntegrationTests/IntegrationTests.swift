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

import Crypto
import Foundation
import Logging
import NIOConcurrencyHelpers
import NIOCore
import NIOEmbedded
import NIOPosix
import NIOQUICHelpers
import Synchronization
import Testing

@testable import NIOQUIC

@Suite(.timeLimit(.minutes(1)))
struct IntegrationTests {
    @available(anyAppleOS 27, *)
    private func withIsolatedPair(
        maxIdleTimeout: Duration = .milliseconds(5000),
        clientKeepAliveTime: Duration? = nil,
        extraClientALPNs: [String] = [],
        clientDebugChannelInitializer: (@Sendable (any Channel) throws -> Void)? = nil,
        clientConnectionIDGenerator: any QUICConnectionID.Generator = QUICConnectionID.RandomGenerator(),
        serverConnectionIDGenerator: any QUICConnectionID.Generator = QUICConnectionID.RandomGenerator(),
        serverMaxGracefulShutdownDuration: Duration? = .seconds(60),
        _ body: (
            _ clientChannel: any Channel,
            _ serverChannel: any Channel,
            _ serverMultiplexer: QUICHandler<QUICStreamChannels>.ConnectionMultiplexer<
                NIOAsyncChannel<ByteBuffer, ByteBuffer>
            >,
            _ clientMultiplexer: QUICHandler<QUICStreamChannels>.ConnectionMultiplexer<Never>
        ) async throws -> Void
    ) async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup(numberOfThreads: 1)
        do {
            let (clientChannel, serverChannel, serverMultiplexer, clientMultiplexer) =
                try await makeClientAndServerPair(
                    testMode: .network(eventLoopGroup: eventLoopGroup, host: "127.0.0.1"),
                    maxIdleTimeout: maxIdleTimeout,
                    clientKeepAliveTime: clientKeepAliveTime,
                    extraClientALPNs: extraClientALPNs,
                    clientDebugChannelInitializer: clientDebugChannelInitializer,
                    clientConnectionIDGenerator: clientConnectionIDGenerator,
                    serverConnectionIDGenerator: serverConnectionIDGenerator,
                    serverMaxGracefulShutdownDuration: serverMaxGracefulShutdownDuration
                )
            try await body(clientChannel, serverChannel, serverMultiplexer, clientMultiplexer)
            try? await clientChannel.close()
            try? await serverChannel.close()
            try await eventLoopGroup.shutdownGracefully()
        } catch {
            try? await eventLoopGroup.shutdownGracefully()
            throw error
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testHTTP09Requests() async throws {
        // To open more streams you will need to plumb this through on the QUIC stream options. Max is 8.
        let requestCount = 6

        try await self.withIsolatedPair { _, serverChannel, serverMultiplexer, clientMultiplexer in
            let connection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    #expect(buffer == .init(string: "GET /foo"))
                                    try await outbound.write(.init(string: "<b>Success</b>"))
                                    outbound.finish()
                                }
                            }
                        }
                    }
                }

                let responses = Atomic(0)
                for _ in 0..<requestCount {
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

                        for try await buffer in inbound {
                            #expect(buffer == .init(string: "<b>Success</b>"))
                            responses.wrappingAdd(1, ordering: .sequentiallyConsistent)
                        }
                    }
                }

                #expect(responses.load(ordering: .sequentiallyConsistent) == requestCount)

                group.cancelAll()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testNewStreamAfterStreamIteratorCancelled() async throws {
        /// The server received an inbound stream on a connection after the task consuming inbound streams has been cancelled.
        /// This means the asyncchannel is dropped.
        /// This tests that the quic connection retains ownership and takes care of shutting down the asyncchannel
        /// If it did not, the asycnchannel would fatalError in its deinit
        try await self.withIsolatedPair { _, serverChannel, serverMultiplexer, clientMultiplexer in
            let connection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            enum Event {
                case cancelServer
                case makeRequest
            }

            try await withThrowingTaskGroup(of: Void.self) { group in
                let (eventStream, eventContinutation) = AsyncStream.makeStream(of: Event.self)
                group.addTask {
                    // Server waiting for incoming connection and expect one request on it
                    var connectionIterator = serverMultiplexer.inboundConnections.makeAsyncIterator()
                    let firstConnection = await connectionIterator.next()!

                    var streamIterator = firstConnection.inboundStreams.makeAsyncIterator()

                    eventContinutation.yield(.cancelServer)

                    // stream iterator should now be cancelled. Now we send in a request
                    eventContinutation.yield(.makeRequest)

                    // Stream doesn't come because we're cancelled
                    let firstStream = await streamIterator.next()
                    #expect(firstStream == nil)

                    // No more connections
                    let nextConnection = await connectionIterator.next()
                    #expect(nextConnection == nil)

                    // test is finished
                    eventContinutation.finish()
                }

                // The server will drive the event stream so we can send it requests when it wants
                for await event in eventStream {
                    switch event {
                    case .cancelServer:
                        group.cancelAll()
                    case .makeRequest:
                        // Make one stream, and write a request on it.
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
                        try await stream.executeThenClose { _, outbound in
                            try await outbound.write(.init(string: "GET /foo"))
                            outbound.finish()
                        }
                    }
                }
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testShutdownForcefully() async throws {
        try await self.withIsolatedPair(
            serverMaxGracefulShutdownDuration: .zero
        ) { _, serverChannel, serverMultiplexer, clientMultiplexer in
            let connection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    #expect(buffer == .init(string: "GET /foo"))
                                    try await outbound.write(.init(string: "<b>Success</b>"))
                                    outbound.finish()
                                }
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

                    for try await buffer in inbound {
                        #expect(buffer == .init(string: "<b>Success</b>"))

                        serverChannel.pipeline.fireUserInboundEventTriggered(ChannelShouldQuiesceEvent())
                        try await serverChannel.closeFuture.get()
                    }
                }

                group.cancelAll()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testCloseInput() async throws {
        try await self.withIsolatedPair { _, serverChannel, serverMultiplexer, clientMultiplexer in
            let connection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    #expect(buffer == .init(string: "GET /foo"))
                                    try await outbound.write(.init(string: "<b>Success</b>"))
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

                    for try await buffer in inbound {
                        #expect(buffer == .init(string: "<b>Success</b>"))
                        outbound.finish()
                    }
                }

                group.cancelAll()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testPing() async throws {
        let testingEventLoop = NIOAsyncTestingEventLoop()

        let (clientChannel, serverChannel, serverMultiplexer, clientMultiplexer) =
            try await makeClientAndServerPair(
                testMode: .testing(eventLoop: testingEventLoop),
                maxIdleTimeout: .milliseconds(2000),
                clientKeepAliveTime: .seconds(1)
            )

        let connection = try await withThrowingTaskGroup { group in
            group.addTask {
                while !Task.isCancelled {
                    try await deliverAllBytes(
                        from: clientChannel as! NIOAsyncTestingChannel,
                        to: serverChannel as! NIOAsyncTestingChannel
                    )
                    try await deliverAllBytes(
                        from: serverChannel as! NIOAsyncTestingChannel,
                        to: clientChannel as! NIOAsyncTestingChannel
                    )
                }
            }
            let connection = try await clientMultiplexer.createNewConnection(
                serverName: "127.0.0.1",
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )
            group.cancelAll()
            return connection
        }

        let clientGotResponse = Atomic(false)

        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask {
                while !Task.isCancelled {
                    try await deliverAllBytes(
                        from: clientChannel as! NIOAsyncTestingChannel,
                        to: serverChannel as! NIOAsyncTestingChannel
                    )
                    try await deliverAllBytes(
                        from: serverChannel as! NIOAsyncTestingChannel,
                        to: clientChannel as! NIOAsyncTestingChannel
                    )
                }
            }

            group.addTask {
                for await connection in serverMultiplexer.inboundConnections {
                    for await stream in connection.inboundStreams {
                        try await stream.executeThenClose { inbound, outbound in
                            for try await buffer in inbound {
                                #expect(buffer == .init(string: "GET /foo"))
                                // Respond after 3 seconds without blocking the server thread
                                await testingEventLoop.advanceTime(by: .seconds(3))
                                try await outbound.write(.init(string: "<b>Success</b>"))
                                outbound.finish()
                            }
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

                for try await buffer in inbound {
                    #expect(buffer == .init(string: "<b>Success</b>"))
                    _ = clientGotResponse.exchange(true, ordering: .sequentiallyConsistent)
                }
            }

            await testingEventLoop.run()
            group.cancelAll()
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelShouldQuiesce_forceClosesConnectionsAfterMaximumGracefulShutdownDuration() async throws {
        let testingEventLoop = NIOAsyncTestingEventLoop()
        let (clientChannel, serverChannel, streamInitializerCompletion) =
            try await Self.makeClientAndServerWithPendingStream(
                testingEventLoop: testingEventLoop,
                serverMaxGracefulShutdownDuration: .seconds(1)
            )

        let serverClosed = Self.recordClose(of: serverChannel)

        serverChannel.pipeline.fireUserInboundEventTriggered(ChannelShouldQuiesceEvent())
        await testingEventLoop.run()
        await testingEventLoop.advanceTime(by: .milliseconds(999))

        // The pending stream initializer stops the connection from closing gracefully.
        #expect(!serverClosed.withLockedValue { $0 })

        // Reaching the deadline forcefully closes the connection. This should let the server channel close.
        await testingEventLoop.advanceTime(by: .milliseconds(1))
        #expect(serverClosed.withLockedValue { $0 })

        // Now complete the stream initializer promise.
        streamInitializerCompletion.succeed()
        try await clientChannel.close()
    }

    @available(anyAppleOS 27, *)
    @Test func testChannelShouldQuiesce_whenAlreadyShuttingDown_isIgnored() async throws {
        let testingEventLoop = NIOAsyncTestingEventLoop()
        let (clientChannel, serverChannel, streamInitializerCompletion) =
            try await Self.makeClientAndServerWithPendingStream(
                testingEventLoop: testingEventLoop,
                serverMaxGracefulShutdownDuration: .seconds(1)
            )

        let serverClosed = Self.recordClose(of: serverChannel)

        serverChannel.pipeline.fireUserInboundEventTriggered(ChannelShouldQuiesceEvent())
        await testingEventLoop.run()
        await testingEventLoop.advanceTime(by: .milliseconds(500))

        // Quiesce again while the first shutdown is still in progress. This must neither close the server early nor
        // restart the shutdown with a new deadline.
        serverChannel.pipeline.fireUserInboundEventTriggered(ChannelShouldQuiesceEvent())
        await testingEventLoop.run()
        #expect(!serverClosed.withLockedValue { $0 })

        await testingEventLoop.advanceTime(by: .milliseconds(499))
        #expect(!serverClosed.withLockedValue { $0 })

        // The deadline set by the first event still applies.
        await testingEventLoop.advanceTime(by: .milliseconds(1))
        #expect(serverClosed.withLockedValue { $0 })

        streamInitializerCompletion.succeed()
        try await clientChannel.close()
    }

    /// Creates a client and server on `testingEventLoop` where the server has one connection which can't close
    /// gracefully, because the initializer of its only stream doesn't complete until `streamInitializerCompletion`
    /// succeeds.
    @available(anyAppleOS 27, *)
    private static func makeClientAndServerWithPendingStream(
        testingEventLoop: NIOAsyncTestingEventLoop,
        serverMaxGracefulShutdownDuration: Duration?
    ) async throws -> (
        clientChannel: any Channel,
        serverChannel: any Channel,
        streamInitializerCompletion: EventLoopPromise<Void>
    ) {
        let streamInitializerStarted = testingEventLoop.makePromise(of: Void.self)
        let streamInitializerCompletion = testingEventLoop.makePromise(of: Void.self)

        let (clientChannel, serverChannel, _, clientMultiplexer) = try await makeClientAndServerPair(
            testMode: .testing(eventLoop: testingEventLoop),
            serverMaxGracefulShutdownDuration: serverMaxGracefulShutdownDuration,
            serverInboundStreamChannelInitializer: { streamChannel in
                streamInitializerStarted.succeed()
                return streamInitializerCompletion.futureResult.flatMap {
                    makeAsyncStreamChannel(streamChannel)
                }
            }
        )
        let testingClientChannel = clientChannel as! NIOAsyncTestingChannel
        let testingServerChannel = serverChannel as! NIOAsyncTestingChannel

        try await withThrowingTaskGroup { group in
            group.addTask {
                while !Task.isCancelled {
                    try await deliverAllBytes(from: testingClientChannel, to: testingServerChannel)
                    try await deliverAllBytes(from: testingServerChannel, to: testingClientChannel)
                }
            }

            let connection = try await clientMultiplexer.createNewConnection(
                serverName: "127.0.0.1",
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )
            let stream = try await connection.createBidirectionalStream { streamInitializer in
                streamInitializer.channel.eventLoop.makeSucceededFuture(streamInitializer.channel)
            }

            // Write some data on the stream; the server only becomes aware of a stream once data is sent on it.
            try await stream.writeAndFlush(ByteBuffer(string: "GET /foo"))
            // Wait for the stream initializer to start.
            try await streamInitializerStarted.futureResult.get()

            group.cancelAll()
        }

        return (clientChannel, serverChannel, streamInitializerCompletion)
    }

    private static func recordClose(of channel: any Channel) -> NIOLockedValueBox<Bool> {
        let closed = NIOLockedValueBox(false)
        channel.closeFuture.whenComplete { _ in
            closed.withLockedValue { $0 = true }
        }
        return closed
    }

    @available(anyAppleOS 27, *)
    @Test func testHandleVeryLargeInitialPackets() async throws {
        // This is like the HTTP/0.9 test, but we send a massive ALPN payload. This is done
        // to cause the initial packet to be spread across multiple datagrams.
        let requestCount = 10

        let recorder = PacketHeaderRecorderHandler()
        let addRecorder: @Sendable (any Channel) throws -> Void = { channel in
            try channel.pipeline.syncOperations.addHandler(recorder, position: .first)
        }

        try await self.withIsolatedPair(
            extraClientALPNs: Array(repeating: "ignored", count: 1000),
            clientDebugChannelInitializer: addRecorder
        ) { _, serverChannel, serverMultiplexer, clientMultiplexer in
            let connection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    #expect(buffer == .init(string: "GET /foo"))
                                    try await outbound.write(.init(string: "<b>Success</b>"))
                                    outbound.finish()
                                }
                            }
                        }
                    }
                }

                let responses = Atomic(0)
                for _ in 0..<requestCount {
                    let stream = try await connection.createBidirectionalStream {
                        let channel = $0.channel
                        return channel.eventLoop.makeCompletedFuture {
                            try NIOAsyncChannel(
                                wrappingChannelSynchronously: channel,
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

                        for try await buffer in inbound {
                            #expect(buffer == .init(string: "<b>Success</b>"))
                            responses.wrappingAdd(1, ordering: .sequentiallyConsistent)
                        }
                    }
                }

                #expect(responses.load(ordering: .sequentiallyConsistent) == 10)

                group.cancelAll()
            }

            let headers = recorder.headers.withLockedValue { $0 }

            // We expect to see all the initial headers (there may be more than one!) using the same SCID.

            let initialHeaders = headers.prefix(while: { $0.type == .initial })
            let initialSCIDs = Set(initialHeaders.map { $0.sourceConnectionID })
            #expect(initialSCIDs.count == 1)
        }
    }

    // This test verifies that when we send an application close error, we don't
    // mistakenly treat our own sent error as a peer error.
    @available(anyAppleOS 27, *)
    @Test func testApplicationCloseErrorDirection() async throws {
        try await self.withIsolatedPair { _, serverChannel, serverMultiplexer, clientMultiplexer in
            let serverReceivedStreamPromise = serverChannel.eventLoop.makePromise(of: Void.self)
            defer { serverReceivedStreamPromise.fail(ChannelError.alreadyClosed) }
            let clientErrorHandler = ClientApplicationCloseHandler()
            let connectionChannelBox: NIOLockedValueBox<(any Channel)?> = NIOLockedValueBox(nil)

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    #expect(buffer == .init(string: "GET /foo"))
                                    serverReceivedStreamPromise.succeed()
                                    // Don't respond - client will close the connection
                                }
                            }
                        }
                    }
                }

                let connection = try await clientMultiplexer.createNewConnection(
                    serverName: serverChannel.localAddress!.ipAddress!,
                    remoteAddress: serverChannel.localAddress!,
                    inboundStreamInitializer: { channel in
                        channel.eventLoop.makeCompletedFuture { fatalError() }
                    }
                )

                // Create a stream and send a request
                let stream = try await connection.createBidirectionalStream { streamInitializer in
                    streamInitializer.channel.eventLoop.makeCompletedFuture {
                        // Capture the connection channel (parent of stream channel) and install error handler
                        let connectionChannel = streamInitializer.channel.parent!
                        connectionChannelBox.withLockedValue { $0 = connectionChannel }
                        try connectionChannel.pipeline.syncOperations.addHandler(clientErrorHandler)

                        return try NIOAsyncChannel(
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

                    // Wait for server to receive the stream
                    try await serverReceivedStreamPromise.futureResult.get()

                    // Get the connection channel and trigger an application close FROM the client
                    connectionChannelBox.withLockedValue { connectionChannel in
                        connectionChannel?.triggerUserOutboundEvent(
                            NIOQUICHelpers.QUICCloseConnectionEvent(
                                code: NIOQUICHelpers.QUICApplicationErrorCode(42)!,
                                reasonPhrase: "client initiated close"
                            ),
                            promise: nil
                        )
                    }
                }

                group.cancelAll()
            }

            // Get the errors caught by the client
            let thrownErrors = await clientErrorHandler.getErrors()

            // Verify that we don't see errors, specifically we don't want to see the outbound error
            // (code 42, reason "client initiated close") being reported as if it came from the peer.
            #expect(thrownErrors.isEmpty, "Unexpected error(s): \(thrownErrors)")
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testIdleTimeout() async throws {
        // Once the connection goes idle for longer than the negotiated max_idle_timeout,
        // SwiftNetwork times it out and reports ETIMEDOUT through the disconnected event. The
        // connection channel must act on that: go inactive and complete its close future.
        let idleTimeout: Duration = .seconds(2)

        try await self.withIsolatedPair(
            maxIdleTimeout: idleTimeout,
            clientKeepAliveTime: nil  // No keepalives - we want idle timeout to fire
        ) { _, serverChannel, serverMultiplexer, clientMultiplexer in
            // The client's connection channel, captured from the stream channel's parent.
            let connectionChannelBox = NIOLockedValueBox<(any Channel)?>(nil)

            try await withThrowingTaskGroup(of: Void.self) { group in
                // Server task - answer one request, then leave the connection alone.
                group.addTask {
                    for await serverConnection in serverMultiplexer.inboundConnections {
                        for await stream in serverConnection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    #expect(buffer == .init(string: "GET /foo"))
                                    try await outbound.write(.init(string: "<b>Success</b>"))
                                    outbound.finish()
                                }
                            }
                            return
                        }
                    }
                }

                // Create connection and make one request
                let connection = try await clientMultiplexer.createNewConnection(
                    serverName: serverChannel.localAddress!.ipAddress!,
                    remoteAddress: serverChannel.localAddress!,
                    inboundStreamInitializer: { channel in
                        channel.eventLoop.makeCompletedFuture { fatalError() }
                    }
                )

                let stream = try await connection.createBidirectionalStream { streamInitializer in
                    streamInitializer.channel.eventLoop.makeCompletedFuture {
                        connectionChannelBox.withLockedValue { $0 = streamInitializer.channel.parent! }
                        return try NIOAsyncChannel(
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

                    for try await buffer in inbound {
                        #expect(buffer == .init(string: "<b>Success</b>"))
                    }
                }

                try await group.waitForAll()
            }

            let connectionChannel = try #require(connectionChannelBox.withLockedValue { $0 })

            // Only the idle timeout can close the client's connectionChannel now. Use a separate timeout
            // to ensure the connection closes at all.
            let closed = try await trackChannelClose(of: connectionChannel, within: idleTimeout + .seconds(2))
            #expect(closed, "Connection channel did not close after the idle timeout elapsed")
            #expect(!connectionChannel.isActive, "Connection channel is still active after the idle timeout")
        }
    }

    // MARK: - Zero-length connection ID tests (RFC 9000 Section 5.1)

    @available(anyAppleOS 27, *)
    @Test func testZeroLengthClientSCID() async throws {
        try await self.verifyPingPongWithCIDLengths(
            clientConnectionIDGenerator: QUICConnectionID.RandomGenerator(connectionIDLength: 0)
        )
    }

    @available(anyAppleOS 27, *)
    @Test func testZeroLengthServerSCID() async throws {
        try await self.verifyPingPongWithCIDLengths(
            serverConnectionIDGenerator: QUICConnectionID.RandomGenerator(connectionIDLength: 0)
        )
    }

    @available(anyAppleOS 27, *)
    @Test func testZeroLengthBothSCIDs() async throws {
        try await self.verifyPingPongWithCIDLengths(
            clientConnectionIDGenerator: QUICConnectionID.RandomGenerator(connectionIDLength: 0),
            serverConnectionIDGenerator: QUICConnectionID.RandomGenerator(connectionIDLength: 0)
        )
    }

    @available(anyAppleOS 27, *)
    @Test func testCustomConnectionIDGenerator() async throws {
        struct PrefixedGenerator: QUICConnectionID.Generator {
            var connectionIDLength: Int = 8
            var counter: UInt8 = 0
            let prefix: UInt8

            init(prefix: UInt8) {
                self.prefix = prefix
            }

            mutating func next() -> QUICConnectionID {
                defer { self.counter += 1 }
                var bytes = InlineArray<20, UInt8>(repeating: 0)
                bytes[0] = self.prefix
                bytes[1] = self.counter
                return QUICConnectionID(bytes: bytes, length: UInt8(self.connectionIDLength))
            }

            mutating func next(
                sourceConnectionID: QUICConnectionID,
                destinationConnectionID: QUICConnectionID
            ) -> QUICConnectionID {
                self.next()
            }
        }

        try await self.verifyPingPongWithCIDLengths(
            clientConnectionIDGenerator: PrefixedGenerator(prefix: 0xCC),
            serverConnectionIDGenerator: PrefixedGenerator(prefix: 0x55)
        )
    }

    @available(anyAppleOS 27, *)
    @Test func testServerAcceptsDCIDAsOwnSCID() async throws {
        // A generator where the server adopts the client's chosen DCID as its SCID.
        // This exercises the next(sourceConnectionID:destinationConnectionID:) path
        // with a generator that actually uses the parameters.
        struct EchoDCIDGenerator: QUICConnectionID.Generator {
            var connectionIDLength: Int = 8
            var counter: UInt8 = 0

            mutating func next() -> QUICConnectionID {
                // Fallback for post-handshake batch generation.
                defer { self.counter += 1 }
                var bytes = InlineArray<20, UInt8>(repeating: 0)
                bytes[0] = 0xEE
                bytes[1] = self.counter
                return QUICConnectionID(bytes: bytes, length: UInt8(self.connectionIDLength))
            }

            mutating func next(
                sourceConnectionID: QUICConnectionID,
                destinationConnectionID: QUICConnectionID
            ) -> QUICConnectionID {
                destinationConnectionID
            }
        }

        try await self.verifyPingPongWithCIDLengths(
            serverConnectionIDGenerator: EchoDCIDGenerator()
        )
    }

    @available(anyAppleOS 27, *)
    private func verifyPingPongWithCIDLengths(
        clientConnectionIDGenerator: any QUICConnectionID.Generator = QUICConnectionID.RandomGenerator(),
        serverConnectionIDGenerator: any QUICConnectionID.Generator = QUICConnectionID.RandomGenerator()
    ) async throws {
        try await self.withIsolatedPair(
            clientConnectionIDGenerator: clientConnectionIDGenerator,
            serverConnectionIDGenerator: serverConnectionIDGenerator
        ) { _, serverChannel, serverMultiplexer, clientMultiplexer in
            let connection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    #expect(buffer == .init(string: "ping"))
                                    try await outbound.write(.init(string: "pong"))
                                    outbound.finish()
                                }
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
                    try await outbound.write(.init(string: "ping"))
                    outbound.finish()

                    for try await buffer in inbound {
                        #expect(buffer == .init(string: "pong"))
                    }
                }

                group.cancelAll()
            }
        }
    }
}

@available(anyAppleOS 27, *)
final class PacketHeaderRecorderHandler: ChannelInboundHandler, Sendable {
    typealias InboundIn = AddressedEnvelope<ByteBuffer>
    typealias InboundOut = AddressedEnvelope<ByteBuffer>

    let headers: NIOLockedValueBox<[QUICPacketHeader]>

    init() {
        self.headers = .init([])
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let message = self.unwrapInboundIn(data)
        let header = message.data.parseQUICPacketHeader(
            destinationIDLength: 16  // this is the random ID length
        )
        if let header {
            self.headers.withLockedValue { $0.append(header) }
        }
        context.fireChannelRead(data)
    }
}

@available(anyAppleOS 27, *)
final class ClientApplicationCloseHandler: ChannelInboundHandler, Sendable {
    typealias InboundIn = Never

    private let errors: NIOLockedValueBox<[any Error]>

    init() {
        self.errors = .init([])
    }

    func errorCaught(context: ChannelHandlerContext, error: any Error) {
        self.errors.withLockedValue { $0.append(error) }
        context.fireErrorCaught(error)
    }

    func getErrors() async -> [any Error] {
        self.errors.withLockedValue { $0 }
    }
}
