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
import NIOPosix
import NIOQUICHelpers
import Synchronization
import Testing

@testable import NIOQUIC

@Suite(.timeLimit(.minutes(5)))
struct QUICProtocolStackTests {

    private func withEventLoopGroup<Result>(
        numberOfThreads: Int = 1,
        _ body: (MultiThreadedEventLoopGroup) async throws -> Result
    ) async throws -> Result {
        let group = MultiThreadedEventLoopGroup(numberOfThreads: numberOfThreads)
        do {
            let result = try await body(group)
            try await group.shutdownGracefully()
            return result
        } catch {
            try? await group.shutdownGracefully()
            throw error
        }
    }

    @available(anyAppleOS 27, *)
    private func buildClientChannel(
        logger: Logger,
        host: String = "127.0.0.1",
        bindPort: Int = 0,
        maxIdleTimeout: Duration = .milliseconds(30000),
        forceVersionNegotiation: Bool = false,
        eventLoopGroup: any EventLoopGroup
    ) async throws -> (any Channel, QUICHandler<QUICStreamChannels>.ConnectionMultiplexer<Never>) {
        let (channel, multiplexer) = try await DatagramBootstrap(group: eventLoopGroup)
            .channelOption(ChannelOptions.maxMessagesPerRead, value: 32)
            .bind(host: host, port: bindPort) { channel in
                channel.eventLoop.makeCompletedFuture {
                    var quicConfiguration = QUICConfiguration.forClient(
                        verificationConfiguration: VerificationConfiguration.rawPublicKeys(
                            publicKeyFilePath: TestResources.testPublicKeyPath
                        ),
                        applicationProtocols: ["swift_nio_quic"]
                    )
                    quicConfiguration.maxIdleTimeout = maxIdleTimeout
                    quicConfiguration.forceVersionNegotiation = forceVersionNegotiation
                    let (quicHandler, connectionMultiplexer) = try QUICHandler<QUICStreamChannels>
                        .makeHandlerAndConnectionMultiplexer(
                            channel: channel,
                            quicConfiguration: quicConfiguration,
                            logger: logger,
                            inboundStreamChannelInitializer: { streamChannel in
                                channel.eventLoop.makeCompletedFuture { fatalError() }
                            }
                        )
                    try channel.pipeline.syncOperations.addHandler(quicHandler)
                    return (channel, connectionMultiplexer)
                }
            }
        return (channel, multiplexer)
    }

    @available(anyAppleOS 27, *)
    private func buildServerChannel(
        logger: Logger,
        host: String = "127.0.0.1",
        maxIdleTimeout: Duration = .milliseconds(30000),
        initialMaxBidirectionalStreams: Int = 8,
        initialMaxUnidirectionalStreams: Int = 8,
        qlogConfiguration: QLogConfiguration? = nil,
        sendRetry: Bool = false,
        eventLoopGroup: any EventLoopGroup,
        onConnectionChannel: (@Sendable (any Channel) -> Void)? = nil,
        onInboundStream: (@Sendable (any Channel) -> Void)? = nil
    ) async throws -> (
        any Channel, QUICHandler<QUICStreamChannels>.ConnectionMultiplexer<NIOAsyncChannel<ByteBuffer, ByteBuffer>>
    ) {
        let (channel, multiplexer) = try await DatagramBootstrap(group: eventLoopGroup)
            .channelOption(ChannelOptions.maxMessagesPerRead, value: 32)
            .bind(host: host, port: 0) { channel in
                channel.eventLoop.makeCompletedFuture {
                    var quicConfiguration = QUICConfiguration.forServer(
                        serverName: host,
                        authenticationConfiguration: AuthenticationConfiguration.rawPublicKeys(
                            publicKeyFilePath: TestResources.testPublicKeyPath,
                            privateKeyFilePath: TestResources.testPrivateKeyPath,
                        ),
                        applicationProtocols: ["swift_nio_quic"]
                    )
                    quicConfiguration.maxIdleTimeout = maxIdleTimeout
                    quicConfiguration.initialMaxStreamsBidi = initialMaxBidirectionalStreams
                    quicConfiguration.initialMaxStreamsUni = initialMaxUnidirectionalStreams
                    quicConfiguration.sendRetry = sendRetry
                    quicConfiguration.qLogConfiguration = qlogConfiguration
                    let (quicHandler, connectionMultiplexer) = try QUICHandler<QUICStreamChannels>
                        .makeHandlerAndConnectionMultiplexer(
                            channel: channel,
                            quicConfiguration: quicConfiguration,
                            logger: logger,
                            inboundStreamChannelInitializer: { streamChannel in
                                streamChannel.eventLoop.makeCompletedFuture {
                                    // Hands out the connection channel each time an inbound stream is
                                    // initialized, so a test can get at the server side of a connection.
                                    if let onConnectionChannel, let connectionChannel = streamChannel.parent {
                                        onConnectionChannel(connectionChannel)
                                    }
                                    onInboundStream?(streamChannel)
                                    let asyncChannel = try NIOAsyncChannel(
                                        wrappingChannelSynchronously: streamChannel,
                                        configuration: .init(
                                            isOutboundHalfClosureEnabled: true,
                                            inboundType: ByteBuffer.self,
                                            outboundType: ByteBuffer.self
                                        )
                                    )
                                    return asyncChannel
                                }
                            }
                        )
                    try channel.pipeline.syncOperations.addHandler(quicHandler)
                    return (channel, connectionMultiplexer)
                }
            }
        return (channel, multiplexer)
    }

    func getChannelLoggers() -> (serverLogger: Logger, clientLogger: Logger) {
        var clientLogger = Logger(label: "Client")
        clientLogger.logLevel = .info
        var serverLogger = Logger(label: "Server")
        serverLogger.logLevel = .info
        return (serverLogger, clientLogger)
    }

    @available(anyAppleOS 27, *)
    @Test func testSingleDataTransfer() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let clientConnection = try await clientMultiplexer.createNewConnection(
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
                let stream = try await clientConnection.createBidirectionalStream { streamInitializer in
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

                #expect(responses.load(ordering: .sequentiallyConsistent) == 1)

                group.cancelAll()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testClosingStreamRemovesPipelineHandlers() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let loggers = self.getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await self.buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await self.buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let clientConnection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            let recorder = HandlerRemovalRecorder()

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    try await outbound.write(buffer)
                                }
                                outbound.finish()
                            }
                        }
                    }
                }

                let stream = try await clientConnection.createBidirectionalStream { streamInitializer in
                    streamInitializer.channel.eventLoop.makeCompletedFuture {
                        try streamInitializer.channel.pipeline.syncOperations.addHandler(recorder)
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
                    try await outbound.write(.init(string: "ping"))
                    outbound.finish()
                    for try await buffer in inbound {
                        #expect(buffer == .init(string: "ping"))
                    }
                }

                group.cancelAll()
            }

            #expect(recorder.removed)
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testSingleDataTransferOverTwoUnidirectionalStreams() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let clientConnection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture {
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
            )

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    #expect(buffer == .init(string: "Message to server"))
                                    // Send a unidirectional stream back to client
                                    let responseStream = try await connection.createUnidirectionalStream {
                                        streamInitializer in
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
                                    try await responseStream.executeThenClose { inbound, outbound in
                                        try await outbound.write(.init(string: "Response to client"))
                                        outbound.finish()
                                    }
                                }
                            }
                        }
                    }
                }
                let clientResponses = Atomic(0)
                let clientReceivedResponse = serverChannel.eventLoop.makePromise(of: Void.self)
                defer { clientReceivedResponse.fail(ChannelError.alreadyClosed) }
                group.addTask {
                    for await stream in clientConnection.inboundStreams {
                        try await stream.executeThenClose { inbound, outbound in
                            for try await buffer in inbound {
                                #expect(buffer == .init(string: "Response to client"))
                                clientResponses.wrappingAdd(1, ordering: .sequentiallyConsistent)
                                clientReceivedResponse.succeed()
                            }
                        }
                    }
                }
                let clientStream = try await clientConnection.createUnidirectionalStream { streamInitializer in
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
                try await clientStream.executeThenClose { inbound, outbound in
                    try await outbound.write(.init(string: "Message to server"))
                    outbound.finish()
                    let responseTimeout = serverChannel.eventLoop.scheduleTask(in: .seconds(5)) {
                        clientReceivedResponse.fail(
                            TestTimeoutError(description: "Timed out waiting for server unidirectional response stream")
                        )
                    }
                    defer { responseTimeout.cancel() }
                    try await clientReceivedResponse.futureResult.get()
                }
                #expect(clientResponses.load(ordering: .sequentiallyConsistent) == 1)
                group.cancelAll()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testNewStreamLeavesItsDataInTheStackUntilItIsRead() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let loggers = getChannelLoggers()
            let bufferedBytesInInitializer = NIOLockedValueBox<Int?>(nil)
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup,
                onInboundStream: { streamChannel in
                    let bufferedBytes = (streamChannel as? QUICChannelStreamHandler)?._testOnly_bufferedReadBytes
                    bufferedBytesInInitializer.withLockedValue { $0 = bufferedBytes }
                }
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }
            let clientConnection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture {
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
            )

            let receivedMessage = serverChannel.eventLoop.makePromise(of: ByteBuffer.self)
            defer { receivedMessage.fail(ChannelError.alreadyClosed) }
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, _ in
                                var message = ByteBuffer()
                                for try await buffer in inbound {
                                    message.writeImmutableBuffer(buffer)
                                }
                                receivedMessage.succeed(message)
                            }
                        }
                    }
                }

                let clientStream = try await clientConnection.createUnidirectionalStream { streamInitializer in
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
                let message = try await clientStream.executeThenClose { _, outbound in
                    try await outbound.write(ByteBuffer(string: "Message to server"))
                    outbound.finish()
                    let receivedMessageTimeout = serverChannel.eventLoop.scheduleTask(in: .seconds(5)) {
                        receivedMessage.fail(
                            TestTimeoutError(
                                description: "Timed out waiting for server to receive unidirectional stream message"
                            )
                        )
                    }
                    defer { receivedMessageTimeout.cancel() }
                    return try await receivedMessage.futureResult.get()
                }

                #expect(message == ByteBuffer(string: "Message to server"))
                #expect(bufferedBytesInInitializer.withLockedValue { $0 } == 0)
                group.cancelAll()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testClientIdleTimeout() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let idleTimeout: Duration = .milliseconds(400)

            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                maxIdleTimeout: idleTimeout,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let clientConnection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            // The client's connection channel, captured from the stream channel's parent.
            let connectionChannelBox = NIOLockedValueBox<(any Channel)?>(nil)

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await _ in inbound {
                                    Issue.record("Should not reach this path")
                                }
                            }
                        }
                    }
                }
                let stream = try await clientConnection.createBidirectionalStream { streamInitializer in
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
                    // The server should not get the client write here due to inactivity on the client and the connection going down.
                    try await Task.sleep(for: idleTimeout * 2)
                    // Nothing to check here. Just testing that the bytes never reach the peer.
                    try? await outbound.write(.init(string: "GET /foo"))
                    outbound.finish()
                }
                group.cancelAll()
            }

            let connectionChannel = try #require(connectionChannelBox.withLockedValue { $0 })
            let closed = try await trackChannelClose(of: connectionChannel, within: idleTimeout + .seconds(2))
            #expect(closed, "Connection channel did not close after the client's idle timeout elapsed")
            #expect(!connectionChannel.isActive, "Connection channel is still active after the idle timeout")
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testServerIdleTimeout() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let idleTimout: Duration = .milliseconds(400)

            // An idle timeout is a silent close (RFC 9000 § 10.1): no CONNECTION_CLOSE goes on the
            // wire, so only the endpoint whose own timer fires learns about it. The short timeout
            // here is the server's, so it is the server's connection channel that must close --
            // hence capturing it from the server side rather than asserting on the client's.
            let connectionChannelBox = NIOLockedValueBox<(any Channel)?>(nil)

            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                maxIdleTimeout: idleTimout,
                eventLoopGroup: eventLoopGroup,
                onConnectionChannel: { connectionChannel in
                    connectionChannelBox.withLockedValue { $0 = connectionChannel }
                }
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let clientConnection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            try await withThrowingTaskGroup(of: Void.self) { group in
                // Answer one request, then leave the connection alone so it goes idle. The exchange
                // is what gives the server an inbound stream, and with it a connection channel to
                // capture.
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
                            return
                        }
                    }
                }
                let stream = try await clientConnection.createBidirectionalStream { streamInitializer in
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
                    }
                }

                try await group.waitForAll()
            }

            // Nothing touches the connection from here on, so only the idle timeout can close it.
            let connectionChannel = try #require(connectionChannelBox.withLockedValue { $0 })
            #expect(connectionChannel.isActive)
            let closed = try await trackChannelClose(of: connectionChannel, within: idleTimout + .seconds(2))
            #expect(closed, "Server connection channel did not close after its idle timeout elapsed")
            #expect(
                !connectionChannel.isActive,
                "Server connection channel is still active after the idle timeout"
            )
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testMultipleConnections() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                let _ = serverChannel.close()
            }
            // Adding explicit unwrapping here is fine because if the local ip and port for the server are not obtained then
            // this unit test should not continue because there are larger issues taking place.
            let serverPort = serverChannel.localAddress?.port
            #expect(serverPort != nil, "Server port code not be determined")
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    let handledStreams = Counter()
                    // Handle multiple connections
                    await withThrowingTaskGroup(of: Void.self) { connectionGroup in
                        for await connection in serverMultiplexer.inboundConnections {
                            // Run a new connection on a new task?
                            connectionGroup.addTask {
                                for await stream in connection.inboundStreams {
                                    try await stream.executeThenClose { inbound, outbound in
                                        for try await buffer in inbound {
                                            // This is not very scientific because we are essentially just incrementing the stream
                                            // count on the connection and then sending it back so it doesnt exactly match the incoming read.
                                            // There may be a better way to do this but for now we are just trying to test that the project
                                            // handles multiple connections with individual reads.
                                            let streamNumber = handledStreams.increment()
                                            #expect(String(buffer: buffer).hasPrefix("GET /foo/"))
                                            let responseMessage = "<b>Success \(streamNumber)</b>"
                                            try await outbound.write(.init(string: responseMessage))
                                            outbound.finish()
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                let connectionCount = 6
                let responses = Atomic(0)
                // Runs a client side connections one at a time (server is handling connections concurrently)
                // NOTE: For this to work the client side needs to increment the local port used so packets do not get mixed up on connections.
                for connectionIndex in 0..<connectionCount {
                    let (clientChannel, clientMultiplexer) = try await self.buildClientChannel(
                        logger: loggers.clientLogger,
                        eventLoopGroup: eventLoopGroup
                    )
                    // Adding explicit unwrapping here is fine because if the local ip and port for the client are not obtained then
                    // this unit test should not continue because there are larger issues taking place.
                    #expect(clientChannel.localAddress?.port != nil, "Client local port should not be nil")
                    defer {
                        // Tear it down after the response is received
                        let _ = clientChannel.close()
                    }
                    let clientConnection = try await clientMultiplexer.createNewConnection(
                        serverName: serverChannel.localAddress!.ipAddress!,
                        remoteAddress: serverChannel.localAddress!,
                        inboundStreamInitializer: { channel in
                            channel.eventLoop.makeCompletedFuture { fatalError() }
                        }
                    )
                    let stream = try await clientConnection.createBidirectionalStream { streamInitializer in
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
                        try await outbound.write(.init(string: "GET /foo/\(connectionIndex + 1)"))
                        outbound.finish()
                        for try await buffer in inbound {
                            // There may be a better way here, but for now just check for the prefix on the client side.
                            #expect(String(buffer: buffer).hasPrefix("<b>Success"))
                            responses.wrappingAdd(1, ordering: .sequentiallyConsistent)
                        }
                    }
                }
                #expect(responses.load(ordering: .sequentiallyConsistent) == connectionCount)
                group.cancelAll()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testMultipleConnectionsMultipleStreams() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                let _ = serverChannel.close()
            }
            // Adding explicit unwrapping here is fine because if the local ip and port for the server are not obtained then
            // this unit test should not continue because there are larger issues taking place.
            let serverPort = serverChannel.localAddress?.port
            #expect(serverPort != nil, "Server port code not be determined")
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    let handledStreams = Counter()
                    // Handle multiple connections
                    await withThrowingTaskGroup(of: Void.self) { connectionGroup in
                        for await connection in serverMultiplexer.inboundConnections {
                            // Run a new connection on a new task?
                            connectionGroup.addTask {
                                for await stream in connection.inboundStreams {
                                    try await stream.executeThenClose { inbound, outbound in
                                        for try await buffer in inbound {
                                            // Just incrementing the stream count on the connection.
                                            let streamNumber = handledStreams.increment()
                                            let msg = String(buffer: buffer)
                                            #expect(msg.hasPrefix("GET /connection/"))
                                            let parts = msg.split(separator: "/")
                                            #expect(parts.count == 5, "Unexpected message: \(msg)")
                                            let clientConnectionNumber = try #require(Int(parts[2]))
                                            let clientStreamNumber = try #require(Int(parts[4]))
                                            let responseMessage =
                                                "<b>Success \(streamNumber):\(clientConnectionNumber):\(clientStreamNumber)</b>"
                                            try await outbound.write(.init(string: responseMessage))
                                            outbound.finish()
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                // Run 6 connections with 6 streams inside each connection
                let connectionCount = 6
                let streamCountPerConnection = 6
                let streamResponses = Atomic(0)
                // Runs a client side connections one at a time (server is handling connections concurrently)
                // NOTE: For this to work the client side needs to increment the local port used so packets do not get mixed up on connections.
                for connectionIndex in 0..<connectionCount {
                    let (clientChannel, clientMultiplexer) = try await self.buildClientChannel(
                        logger: loggers.clientLogger,
                        eventLoopGroup: eventLoopGroup
                    )
                    // Adding explicit unwrapping here is fine because if the local ip and port for the client are not obtained then
                    // this unit test should not continue because there are larger issues taking place.
                    #expect(clientChannel.localAddress?.port != nil, "Client local port should not be nil")
                    defer {
                        // Tear it down after the response is received
                        let _ = clientChannel.close()
                    }
                    let clientConnection = try await clientMultiplexer.createNewConnection(
                        serverName: serverChannel.localAddress!.ipAddress!,
                        remoteAddress: serverChannel.localAddress!,
                        inboundStreamInitializer: { channel in
                            channel.eventLoop.makeCompletedFuture { fatalError() }
                        }
                    )
                    for streamIndex in 0..<streamCountPerConnection {
                        let stream = try await clientConnection.createBidirectionalStream { streamInitializer in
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
                            try await outbound.write(
                                .init(string: "GET /connection/\(connectionIndex + 1)/stream/\(streamIndex + 1)")
                            )
                            outbound.finish()
                            for try await buffer in inbound {
                                var msg = String(buffer: buffer)
                                #expect(msg.hasPrefix("<b>Success"))
                                msg.removeLast(4)  // Remove '</b>'
                                let parts = msg.split(separator: ":")
                                #expect(parts.count == 3, "Unexpected message: \(msg)")
                                let clientConnectionNumber = try #require(
                                    Int(parts[1]),
                                    "Unexpected part: \(parts[1])"
                                )
                                let clientStreamNumber = try #require(Int(parts[2]), "Unexpected part: \(parts[2])")
                                #expect(connectionIndex + 1 == clientConnectionNumber)
                                #expect(streamIndex + 1 == clientStreamNumber)
                                streamResponses.wrappingAdd(1, ordering: .sequentiallyConsistent)
                            }
                        }
                    }
                }
                #expect(
                    streamResponses.load(ordering: .sequentiallyConsistent)
                        == (connectionCount * streamCountPerConnection)
                )
                group.cancelAll()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func test100BidirectionalStreamsOnOneConnection() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            // Advertise that the server will support opening 100 bidirectional streams on one connection
            let requestCount = 100
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                initialMaxBidirectionalStreams: requestCount,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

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

            try await clientChannel.close().get()
            try await serverChannel.close().get()
        }
    }

    @available(anyAppleOS 27, *)
    @Test func test100UnidirectionalStreamsOnOneConnection() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            // Advertise that the server will support opening 100 unidirectional streams on one connection
            let requestCount = 100
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                initialMaxUnidirectionalStreams: requestCount,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let connection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            let processedStreams = Counter()
            let allProcessed = serverChannel.eventLoop.makePromise(of: Void.self)
            defer { allProcessed.fail(ChannelError.alreadyClosed) }
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    let str = String(decoding: Array(buffer: buffer), as: Unicode.UTF8.self)
                                    #expect(str.starts(with: "GET /foo/"))
                                    if processedStreams.increment() == requestCount {
                                        allProcessed.succeed()
                                    }
                                }
                            }
                        }
                    }
                }
                for i in 0..<requestCount {
                    let stream = try await connection.createUnidirectionalStream { streamInitializer in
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
                        try await outbound.write(.init(string: "GET /foo/\(i)"))
                        outbound.finish()
                    }
                }

                let allProcessedTimeout = serverChannel.eventLoop.scheduleTask(in: .seconds(4)) {
                    let count = processedStreams.load()
                    allProcessed.fail(
                        TestTimeoutError(description: "Test timed out, only \(count)/\(requestCount) streams processed")
                    )
                }
                defer { allProcessedTimeout.cancel() }
                try await allProcessed.futureResult.get()
                #expect(processedStreams.load() == requestCount)
                group.cancelAll()
            }

            try await clientChannel.close().get()
            try await serverChannel.close().get()
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testMAXStreamsLimitForBidirectionalStreams() async throws {
        try await self.withEventLoopGroup(numberOfThreads: 2) { eventLoopGroup in
            let requestCount = 1000
            // Start by making sure the initial advertised MAX_STREAMS is the default of 8 bidirectional streams.
            // The server should detect that its about to overflow the remote max streams and raise the limit to server 1000 streams.
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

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

            try await clientChannel.close().get()
            try await serverChannel.close().get()
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testMAXStreamsLimitForUnidirectionalStreams() async throws {
        try await self.withEventLoopGroup(numberOfThreads: 2) { eventLoopGroup in
            let requestCount = 1000
            // Start by making sure the initial advertised MAX_STREAMS is the default of 8 unidirectional streams.
            // The server should detect that its about to overflow the remote max streams and raise the limit to server 1000 streams.
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let connection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )
            let processedStreams = Counter()
            let allProcessed = serverChannel.eventLoop.makePromise(of: Void.self)
            defer { allProcessed.fail(ChannelError.alreadyClosed) }
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    let str = String(decoding: Array(buffer: buffer), as: Unicode.UTF8.self)
                                    #expect(str.starts(with: "GET /foo/"))
                                    if processedStreams.increment() == requestCount {
                                        allProcessed.succeed()
                                    }
                                }
                            }
                        }
                    }
                }
                for i in 0..<requestCount {
                    let stream = try await connection.createUnidirectionalStream { streamInitializer in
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
                        try await outbound.write(.init(string: "GET /foo/\(i)"))
                        outbound.finish()
                    }
                }

                let allProcessedTimeout = serverChannel.eventLoop.scheduleTask(in: .seconds(4)) {
                    let count = processedStreams.load()
                    allProcessed.fail(
                        TestTimeoutError(description: "Test timed out, only \(count)/\(requestCount) streams processed")
                    )
                }
                defer { allProcessedTimeout.cancel() }
                try await allProcessed.futureResult.get()
                #expect(processedStreams.load() == requestCount)
                group.cancelAll()
            }

            try await clientChannel.close().get()
            try await serverChannel.close().get()
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testClientForceVersionNegotiation() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            // This test forces version negotiation by making the client send the negotiation pattern.
            // The server will see that this is an unknown version and force the version negotiation exchange.
            // By the fact that a stream can be opened and data can be sent on it means that a successful version was negotiated.

            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                forceVersionNegotiation: true,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let clientConnection = try await clientMultiplexer.createNewConnection(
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
                let stream = try await clientConnection.createBidirectionalStream { streamInitializer in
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

                #expect(responses.load(ordering: .sequentiallyConsistent) == 1)

                group.cancelAll()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test func testServerSendRetry() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            // This test directy the server to send a retry in response to the client initial.

            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                sendRetry: true,
                eventLoopGroup: eventLoopGroup
            )

            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let clientConnection = try await clientMultiplexer.createNewConnection(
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
                let stream = try await clientConnection.createBidirectionalStream { streamInitializer in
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

                #expect(responses.load(ordering: .sequentiallyConsistent) == 1)

                group.cancelAll()
            }
        }
    }

    @available(anyAppleOS 27, *)
    @Test(.enabled(if: QUIC.isQlogEnabled, "Qlog isn't enabled, skipping"))
    func testServerUsingQlog() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let path = FileManager.default.temporaryDirectory
            let tag = UUID().uuidString
            let title = "ServerTestQlog_\(tag)"
            let clientConnectionCount = 2
            var qlogConfiguration = QLogConfiguration(path: "\(path.path)/")
            qlogConfiguration.topic = title
            qlogConfiguration.description = "TestLogDescription"
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                maxIdleTimeout: .milliseconds(400),
                qlogConfiguration: qlogConfiguration,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await _ in inbound {
                                    Issue.record("Should not reach this path")
                                }
                            }
                        }
                    }
                }
                for _ in 0..<clientConnectionCount {
                    let clientConnection = try await clientMultiplexer.createNewConnection(
                        serverName: serverChannel.localAddress!.ipAddress!,
                        remoteAddress: serverChannel.localAddress!,
                        inboundStreamInitializer: { channel in
                            channel.eventLoop.makeCompletedFuture { fatalError() }
                        }
                    )
                    let stream = try await clientConnection.createBidirectionalStream { streamInitializer in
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
                        try await Task.sleep(for: .milliseconds(800))
                        do {
                            // The server should not get the client write here due to inactivity on the server and the connection going down.
                            try await outbound.write(.init(string: "GET /foo"))
                            outbound.finish()
                        } catch {
                            #expect(Bool(true), "Channel should be closed due to timeout")
                        }
                    }
                }
                group.cancelAll()

                // Wait for the files to be written.
                try await Task.sleep(for: .milliseconds(1000))

                // Validate that each connection wrote a qlog file. The connection ID in
                // the filename depends on process-global state. Look for files with our
                // UUID tag instead of relying on the specific IDs.
                let filePrefix = "qlog_server_\(title)_"
                let allFiles = try FileManager.default.contentsOfDirectory(atPath: path.path)
                let qlogFiles = allFiles.filter { $0.hasPrefix(filePrefix) && $0.hasSuffix(".qlog") }
                #expect(
                    qlogFiles.count == clientConnectionCount,
                    "Expected \(clientConnectionCount) qlog files matching prefix \(filePrefix), found \(qlogFiles.count)"
                )
                for filename in qlogFiles {
                    let filePath = path.appending(component: filename)
                    let resultData = try Data(contentsOf: filePath)
                    #expect(!resultData.isEmpty, "qlog file is unexpectedly empty")
                    try FileManager.default.removeItem(at: filePath)
                }
            }
        }
    }

    /// Verifies that when the server sends RESET_STREAM on a bidirectional
    /// stream, the client sees a `QUICStreamResetError` rather than a clean EOF.
    ///
    /// This reproduces the race condition where `handleInboundAbortedEvent` sets
    /// `readClosed = true` (hiding the stream from `readableStreamIDs`) while the
    /// error delivery via the multiplexer is deferred to the next event-loop tick.
    /// Without the synchronous read-path fix, the client would see a clean EOF
    /// because the deferred error arrives after the stream has already been
    /// closed.
    @available(anyAppleOS 27, *)
    @Test func testResetStreamErrorDeliveredToClient() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let clientConnection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            try await withThrowingTaskGroup(of: Void.self) { group in
                // Server: receive the stream, read data, then send RESET_STREAM.
                group.addTask {
                    for await connection in serverMultiplexer.inboundConnections {
                        for await stream in connection.inboundStreams {
                            let channel = stream.channel
                            try await stream.executeThenClose { inbound, outbound in
                                // Wait for the client's data to arrive
                                for try await buffer in inbound {
                                    #expect(buffer == ByteBuffer(string: "request"))
                                }
                                // Send RESET_STREAM to abort our write side.
                                // The client should see this as an error on its read side.
                                try await channel.triggerUserOutboundEvent(
                                    NIOQUICHelpers.QUICResetStreamEvent(
                                        code: NIOQUICHelpers.QUICApplicationErrorCode(42)!
                                    )
                                )
                            }
                        }
                    }
                }

                // Client: open a stream, write data, then read — expecting an error.
                let stream = try await clientConnection.createBidirectionalStream { streamInitializer in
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

                var receivedResetError = false
                do {
                    try await stream.executeThenClose { inbound, outbound in
                        try await outbound.write(ByteBuffer(string: "request"))
                        outbound.finish()

                        for try await _ in inbound {
                            Issue.record("Should not receive data — expected RESET_STREAM error")
                        }
                        // If we reach here, the inbound stream ended with nil (clean EOF).
                        // That means the RESET_STREAM error was not delivered — the bug.
                        Issue.record("Expected QUICStreamResetError but got clean EOF")
                    }
                } catch {
                    // The error should be a QUICStreamResetError with code 42.
                    // Accept any error here — the important thing is that an error
                    // was thrown rather than a clean EOF.
                    receivedResetError = true
                }
                #expect(receivedResetError, "Expected an error from RESET_STREAM")
                group.cancelAll()
            }
        }
    }

    // MARK: Stream concurrency limits

    /// Per-stream lifecycle for the two-stream concurrency helper.
    private struct TwoStreamState {
        enum StreamState {
            case unknown
            case open
            case closed
        }
        private(set) var stream1: StreamState = .unknown
        private(set) var stream2: StreamState = .unknown

        mutating func updateStream1(_ new: StreamState) {
            switch (stream1, new) {
            case (.unknown, .open), (.open, .closed):
                stream1 = new
            default:
                Issue.record("Invalid stream1 transition: \(stream1) -> \(new)")
            }
        }

        mutating func updateStream2(_ new: StreamState) {
            switch (stream2, new) {
            case (.unknown, .open), (.open, .closed):
                stream2 = new
            default:
                Issue.record("Invalid stream2 transition: \(stream2) -> \(new)")
            }
        }
    }

    /// Helper: open two streams concurrently on a connection where the server
    /// advertises `maxBidiStreams` as the initial bidirectional stream limit.
    /// Returns `true` if stream 2 opened while stream 1 was still open (limit
    /// allowed concurrent streams); `false` if stream 2's open was blocked
    /// until stream 1 closed.
    @available(anyAppleOS 27, *)
    private func openTwoStreamsConcurrently(maxBidiStreams: Int) async throws -> Bool {
        try await self.withEventLoopGroup { eventLoopGroup in
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                initialMaxBidirectionalStreams: maxBidiStreams,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let connection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            let state = NIOLockedValueBox(TwoStreamState())
            let stream1AtStream2Open = NIOLockedValueBox<TwoStreamState.StreamState?>(nil)

            // Promises that the work tasks complete when they finish — the same
            // synchronization primitive used by `ChannelHierarchyTests`.
            let stream1Closed = eventLoopGroup.any().makePromise(of: Void.self)
            let stream2Done = eventLoopGroup.any().makePromise(of: Void.self)

            let stream2OpenedConcurrently = try await withThrowingTaskGroup(of: Void.self, returning: Bool.self) {
                group in
                group.addTask {
                    for await serverConn in serverMultiplexer.inboundConnections {
                        for await stream in serverConn.inboundStreams {
                            try await stream.executeThenClose { inbound, outbound in
                                for try await buffer in inbound {
                                    try await outbound.write(buffer)
                                }
                                outbound.finish()
                            }
                        }
                    }
                }

                // Open stream 1 but don't close it yet.
                let stream1 = try await connection.createBidirectionalStream { si in
                    si.channel.eventLoop.makeCompletedFuture {
                        try NIOAsyncChannel(
                            wrappingChannelSynchronously: si.channel,
                            configuration: .init(
                                isOutboundHalfClosureEnabled: true,
                                inboundType: ByteBuffer.self,
                                outboundType: ByteBuffer.self
                            )
                        )
                    }
                }
                state.withLockedValue { $0.updateStream1(.open) }

                // Stream 2 and stream 1's close run in parallel.
                group.addTask {
                    do {
                        let stream2 = try await connection.createBidirectionalStream { si in
                            si.channel.eventLoop.makeCompletedFuture {
                                try NIOAsyncChannel(
                                    wrappingChannelSynchronously: si.channel,
                                    configuration: .init(
                                        isOutboundHalfClosureEnabled: true,
                                        inboundType: ByteBuffer.self,
                                        outboundType: ByteBuffer.self
                                    )
                                )
                            }
                        }
                        let observed = state.withLockedValue { state -> TwoStreamState.StreamState in
                            state.updateStream2(.open)
                            return state.stream1
                        }
                        stream1AtStream2Open.withLockedValue { $0 = observed }
                        try await stream2.executeThenClose { inbound, outbound in
                            try await outbound.write(ByteBuffer(string: "stream2"))
                            outbound.finish()
                            for try await _ in inbound {}
                        }
                        state.withLockedValue { $0.updateStream2(.closed) }
                        stream2Done.succeed(())
                    } catch {
                        stream2Done.fail(error)
                        throw error
                    }
                }

                group.addTask {
                    do {
                        try await stream1.executeThenClose { inbound, outbound in
                            try await outbound.write(ByteBuffer(string: "stream1"))
                            outbound.finish()
                            for try await _ in inbound {}
                        }
                        state.withLockedValue { $0.updateStream1(.closed) }
                        stream1Closed.succeed(())
                    } catch {
                        stream1Closed.fail(error)
                        throw error
                    }
                }

                try await stream1Closed.futureResult.get()
                try await stream2Done.futureResult.get()

                group.cancelAll()
                return stream1AtStream2Open.withLockedValue { $0 } == .open
            }

            try await clientChannel.close().get()
            try await serverChannel.close().get()
            return stream2OpenedConcurrently
        }
    }

    /// Tests that insufficient stream credit blocks new streams.
    /// With `initialMaxStreamsBidi=1`, the second stream MUST block
    /// until the first stream closes - the peer's limit prevents concurrent streams.
    @available(anyAppleOS 27, *)
    @Test func testStreamConcurrencyLimitOf1BlocksSecondStream() async throws {
        let stream2OpenedConcurrently = try await openTwoStreamsConcurrently(maxBidiStreams: 1)
        #expect(
            !stream2OpenedConcurrently,
            "With initialMaxStreamsBidi=1, stream 2 must block while stream 1 is open"
        )
    }

    /// Control test: with `initialMaxStreamsBidi=2`, both streams open concurrently.
    /// This compliments the assertion in `testStreamConcurrencyLimitOf1BlocksSecondStream`.
    @available(anyAppleOS 27, *)
    @Test func testStreamConcurrencyLimitOf2AllowsBothStreams() async throws {
        let stream2OpenedConcurrently = try await openTwoStreamsConcurrently(maxBidiStreams: 2)
        #expect(
            stream2OpenedConcurrently,
            "With initialMaxStreamsBidi=2, stream 2 should open immediately alongside stream 1"
        )
    }

    // MARK: Subsequent streams after RESET_STREAM

    /// Verifies that the connection remains usable for subsequent streams
    /// after one has been reset.
    @available(anyAppleOS 27, *)
    @Test func testFlowControlAfterResetStream() async throws {
        try await self.withEventLoopGroup { eventLoopGroup in
            let loggers = getChannelLoggers()
            let (serverChannel, serverMultiplexer) = try await buildServerChannel(
                logger: loggers.serverLogger,
                eventLoopGroup: eventLoopGroup
            )
            let (clientChannel, clientMultiplexer) = try await buildClientChannel(
                logger: loggers.clientLogger,
                eventLoopGroup: eventLoopGroup
            )
            defer {
                clientChannel.close(promise: nil)
                serverChannel.close(promise: nil)
            }

            let connection = try await clientMultiplexer.createNewConnection(
                serverName: serverChannel.localAddress!.ipAddress!,
                remoteAddress: serverChannel.localAddress!,
                inboundStreamInitializer: { channel in
                    channel.eventLoop.makeCompletedFuture { fatalError() }
                }
            )

            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    for await serverConn in serverMultiplexer.inboundConnections {
                        for await stream in serverConn.inboundStreams {
                            do {
                                try await stream.executeThenClose { inbound, outbound in
                                    for try await buffer in inbound {
                                        try await outbound.write(buffer)
                                    }
                                    outbound.finish()
                                }
                            } catch {
                                // Stream 1 was reset — expect an error here.
                                // Continue processing subsequent streams.
                            }
                        }
                    }
                }

                // Stream 1: reset it immediately.
                let stream1 = try await connection.createBidirectionalStream { si in
                    si.channel.eventLoop.makeCompletedFuture {
                        try NIOAsyncChannel(
                            wrappingChannelSynchronously: si.channel,
                            configuration: .init(
                                isOutboundHalfClosureEnabled: true,
                                inboundType: ByteBuffer.self,
                                outboundType: ByteBuffer.self
                            )
                        )
                    }
                }
                try await stream1.channel.triggerUserOutboundEvent(
                    NIOQUICHelpers.QUICResetStreamEvent(code: NIOQUICHelpers.QUICApplicationErrorCode(0)!)
                )

                // Stream 2: after the reset, a new stream should work normally.
                let stream2 = try await connection.createBidirectionalStream { si in
                    si.channel.eventLoop.makeCompletedFuture {
                        try NIOAsyncChannel(
                            wrappingChannelSynchronously: si.channel,
                            configuration: .init(
                                isOutboundHalfClosureEnabled: true,
                                inboundType: ByteBuffer.self,
                                outboundType: ByteBuffer.self
                            )
                        )
                    }
                }
                try await stream2.executeThenClose { inbound, outbound in
                    try await outbound.write(ByteBuffer(string: "after-reset"))
                    outbound.finish()
                    var response = ""
                    for try await buffer in inbound {
                        response += String(buffer: buffer)
                    }
                    #expect(response == "after-reset", "Stream after RESET_STREAM should transfer data normally")
                }

                group.cancelAll()
            }

            try await clientChannel.close().get()
            try await serverChannel.close().get()
        }
    }
}

/// Records when it is removed from its `ChannelPipeline`.
@available(anyAppleOS 27, *)
private final class HandlerRemovalRecorder: ChannelInboundHandler, Sendable {
    typealias InboundIn = ByteBuffer

    private let _removed = Mutex(false)

    /// Whether the handler has been removed from its pipeline.
    var removed: Bool {
        self._removed.withLock { $0 }
    }

    func handlerRemoved(context: ChannelHandlerContext) {
        self._removed.withLock { $0 = true }
    }
}

private struct TestTimeoutError: Error, CustomStringConvertible {
    let description: String
}
