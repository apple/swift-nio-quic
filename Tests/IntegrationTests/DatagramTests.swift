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
import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
import Testing

import struct NIOQUICHelpers.QUICStreamInitializerParameters

@testable import NIOQUIC

@Suite(.timeLimit(.minutes(1)))
struct DatagramTests {

    func getChannelLoggers() -> (serverLogger: Logger, clientLogger: Logger) {
        var clientLogger = Logger(label: "Client")
        clientLogger.logLevel = .info
        var serverLogger = Logger(label: "Server")
        serverLogger.logLevel = .info
        return (serverLogger, clientLogger)
    }

    @available(anyAppleOS 27, *)
    @Test func datagramRoundTrip() async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let loggers = getChannelLoggers()
        let host = "127.0.0.1"
        let payload = ByteBuffer(string: "hello datagram")
        let syncSignal = ByteBuffer(string: "ready")

        let noMoreConnectionsPromise = eventLoopGroup.any().makePromise(of: Void.self)
        let serverReceivedSyncPromise = eventLoopGroup.any().makePromise(of: Void.self)
        let serverReceivedPromise = eventLoopGroup.any().makePromise(of: ByteBuffer.self)
        let clientReceivedEchoPromise = eventLoopGroup.any().makePromise(of: ByteBuffer.self)

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.serverLogger,
            inboundConnectionInitializer: { connectionChannel, streamCreator in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        DatagramCapture(
                            onDatagram: { buffer in
                                serverReceivedPromise.succeed(buffer)
                                connectionChannel.writeAndFlush(buffer, promise: nil)
                            }
                        )
                    )
                }
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.pipeline.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        SyncSignalHandler(receivedPromise: serverReceivedSyncPromise)
                    )
                }
            },
            noMoreConnections: {
                noMoreConnectionsPromise.succeed()
            }
        ).get()
        let serverPort = serverChannel.localAddress!.port!

        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.clientLogger
        ).get()

        let (clientConnectionChannel, streamCreator) = try await connectOutbound(
            clientChannel,
            host: host,
            port: serverPort
        ) { connectionChannel, _ in
            connectionChannel.eventLoop.makeCompletedFuture {
                try connectionChannel.pipeline.syncOperations.addHandler(
                    DatagramCapture(
                        onDatagram: { clientReceivedEchoPromise.succeed($0) }
                    )
                )
            }
        }

        // Open a tiny synchronization stream first. Once the server reads it, the connection was established.
        try await performSyncHandshake(streamCreator, signal: syncSignal, serverReceived: serverReceivedSyncPromise)

        clientConnectionChannel.writeAndFlush(payload, promise: nil)

        let serverReceived = try await serverReceivedPromise.futureResult.get()
        #expect(serverReceived == payload)

        let clientReceived = try await clientReceivedEchoPromise.futureResult.get()
        #expect(clientReceived == payload)

        try await serverChannel.close()
        try await clientChannel.close()
        try await noMoreConnectionsPromise.futureResult.get()
    }

    @available(anyAppleOS 27, *)
    @Test func datagramRoundTripWaitingForReadComplete() async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let loggers = getChannelLoggers()
        let host = "127.0.0.1"
        let payload = ByteBuffer(string: "hello datagram")
        let syncSignal = ByteBuffer(string: "ready")

        let noMoreConnectionsPromise = eventLoopGroup.any().makePromise(of: Void.self)
        let serverReceivedSyncPromise = eventLoopGroup.any().makePromise(of: Void.self)
        let serverReceivedPromise = eventLoopGroup.any().makePromise(of: ByteBuffer.self)
        let clientReceivedEchoPromise = eventLoopGroup.any().makePromise(of: ByteBuffer.self)

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.serverLogger,
            inboundConnectionInitializer: { connectionChannel, streamCreator in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        DatagramCaptureOnReadComplete(
                            onDatagram: { buffer in
                                serverReceivedPromise.succeed(buffer)
                                connectionChannel.writeAndFlush(buffer, promise: nil)
                            }
                        )
                    )
                }
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.pipeline.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        SyncSignalHandler(receivedPromise: serverReceivedSyncPromise)
                    )
                }
            },
            noMoreConnections: {
                noMoreConnectionsPromise.succeed()
            }
        ).get()
        let serverPort = serverChannel.localAddress!.port!

        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.clientLogger
        ).get()

        let (clientConnectionChannel, streamCreator) = try await connectOutbound(
            clientChannel,
            host: host,
            port: serverPort
        ) { connectionChannel, _ in
            connectionChannel.eventLoop.makeCompletedFuture {
                try connectionChannel.pipeline.syncOperations.addHandler(
                    DatagramCaptureOnReadComplete(
                        onDatagram: { clientReceivedEchoPromise.succeed($0) }
                    )
                )
            }
        }

        // Open a tiny synchronization stream first. Once the server reads it, the connection was established.
        try await performSyncHandshake(streamCreator, signal: syncSignal, serverReceived: serverReceivedSyncPromise)

        clientConnectionChannel.writeAndFlush(payload, promise: nil)

        let serverReceived = try await serverReceivedPromise.futureResult.get()
        #expect(serverReceived == payload)

        let clientReceived = try await clientReceivedEchoPromise.futureResult.get()
        #expect(clientReceived == payload)

        try await serverChannel.close()
        try await clientChannel.close()
        try await noMoreConnectionsPromise.futureResult.get()
    }

    @available(anyAppleOS 27, *)
    @Test func datagramsSentBeforeConnectionEstablishmentAreBuffered() async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let loggers = getChannelLoggers()
        let host = "127.0.0.1"
        let payload = ByteBuffer(string: "server speaks first")

        let noMoreConnectionsPromise = eventLoopGroup.any().makePromise(of: Void.self)
        let clientReceivedPromise = eventLoopGroup.any().makePromise(of: ByteBuffer.self)

        let datagramSentPromise = eventLoopGroup.any().makePromise(of: Void.self)

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.serverLogger,
            inboundConnectionInitializer: { connectionChannel, streamCreator in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        DirectlySendADatagramHandler(datagramPayload: payload, eventLoopPromise: datagramSentPromise)
                    )
                }
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.eventLoop.makeSucceededVoidFuture()
            },
            noMoreConnections: {
                noMoreConnectionsPromise.succeed()
            }
        ).get()
        let serverPort = serverChannel.localAddress!.port!

        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.clientLogger
        ).get()

        _ = try await connectOutbound(clientChannel, host: host, port: serverPort) { connectionChannel, _ in
            connectionChannel.eventLoop.makeCompletedFuture {
                try connectionChannel.pipeline.syncOperations.addHandler(
                    DatagramCapture(onDatagram: { clientReceivedPromise.succeed($0) })
                )
            }
        }

        try await datagramSentPromise.futureResult.get()

        let clientReceived = try await clientReceivedPromise.futureResult.get()
        #expect(clientReceived == payload)

        try await serverChannel.close()
        try await clientChannel.close()
        try await noMoreConnectionsPromise.futureResult.get()
    }

    @available(anyAppleOS 27, *)
    @Test func streamRoundTripWithDatagramsEnabled() async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let loggers = getChannelLoggers()
        let host = "127.0.0.1"
        let request = ByteBuffer(string: "GET /foo")
        let response = ByteBuffer(string: "<b>Success</b>")

        let noMoreConnectionsPromise = eventLoopGroup.any().makePromise(of: Void.self)
        let serverReceivedPromise = eventLoopGroup.any().makePromise(of: ByteBuffer.self)
        let clientReceivedPromise = eventLoopGroup.any().makePromise(of: ByteBuffer.self)

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.serverLogger,
            inboundConnectionInitializer: { connectionChannel, streamCreator in
                connectionChannel.eventLoop.makeSucceededVoidFuture()
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.pipeline.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        StreamEchoHandler(
                            expectedRequest: request,
                            response: response,
                            receivedPromise: serverReceivedPromise
                        )
                    )
                }
            },
            noMoreConnections: {
                noMoreConnectionsPromise.succeed()
            }
        ).get()
        let serverPort = serverChannel.localAddress!.port!

        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.clientLogger
        ).get()

        let (_, streamCreator) = try await connectOutbound(clientChannel, host: host, port: serverPort)

        let streamChannel = try await streamCreator.createBidirectionalStream { streamInitializer in
            streamInitializer.channel.eventLoop.makeCompletedFuture {
                try streamInitializer.channel.pipeline.syncOperations.addHandler(
                    ResponseCapture(response: response, receivedPromise: clientReceivedPromise)
                )
                streamInitializer.channel.writeAndFlush(request, promise: nil)
                return streamInitializer.channel
            }
        }.get()

        try await streamChannel.closeFuture.get()

        let serverReceived = try await serverReceivedPromise.futureResult.get()
        #expect(serverReceived == request)

        let clientReceived = try await clientReceivedPromise.futureResult.get()
        #expect(clientReceived == response)

        try await serverChannel.close()
        try await clientChannel.close()
        try await noMoreConnectionsPromise.futureResult.get()
    }

    @available(anyAppleOS 27, *)
    @Test func unidirectionalDatagramAdvertisement() async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let loggers = getChannelLoggers()
        let host = "127.0.0.1"
        let syncSignal = ByteBuffer(string: "ready")
        let clientToServer = ByteBuffer(string: "client to server datagram")
        let serverToClient = ByteBuffer(string: "server to client datagram")

        let serverGotSync = eventLoopGroup.any().makePromise(of: Void.self)

        let serverConnectionChannelPromise = eventLoopGroup.any().makePromise(of: (any Channel).self)
        let serverReceivedClientToServer = eventLoopGroup.any().makePromise(of: Void.self)
        let serverReceivedSecondClientToServer = eventLoopGroup.any().makePromise(of: Void.self)
        let secondClientToServer = ByteBuffer(string: "second client to server datagram")
        // Expected to stay empty.
        let clientReceivedDatagrams = NIOLockedValueBox<[ByteBuffer]>([])
        // No errors are expected on either connection channel.
        let caughtErrors = NIOLockedValueBox<[String]>([])

        // Server advertises datagram support (.max); client advertises none (0).
        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.serverLogger,
            maxDatagramFrameSize: .max,
            inboundConnectionInitializer: { connectionChannel, streamCreator in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        ErrorRecordingHandler(errors: caughtErrors)
                    )
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        DatagramCapture(onDatagram: { buffer in
                            if buffer == clientToServer {
                                serverReceivedClientToServer.succeed()
                            } else if buffer == secondClientToServer {
                                serverReceivedSecondClientToServer.succeed()
                            }
                        })
                    )
                    serverConnectionChannelPromise.succeed(connectionChannel)
                }
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        SyncSignalHandler(receivedPromise: serverGotSync)
                    )
                }
            },
            noMoreConnections: {}
        ).get()
        let serverPort = serverChannel.localAddress!.port!

        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.clientLogger,
            maxDatagramFrameSize: 0
        ).get()

        let clientConnectionClosed = NIOLockedValueBox<Bool>(false)
        let (clientConnectionChannel, streamCreator) = try await connectOutbound(
            clientChannel,
            host: host,
            port: serverPort
        ) { connectionChannel, _ in
            connectionChannel.eventLoop.makeCompletedFuture {
                try connectionChannel.pipeline.syncOperations.addHandler(ErrorRecordingHandler(errors: caughtErrors))
                try connectionChannel.pipeline.syncOperations.addHandler(
                    DatagramCapture(onDatagram: { buffer in
                        clientReceivedDatagrams.withLockedValue { $0.append(buffer) }
                    })
                )
            }
        }

        // Establish the connection with a tiny sync stream before sending datagrams.
        try await performSyncHandshake(streamCreator, signal: syncSignal, serverReceived: serverGotSync)

        // The connection must stay open for this test; record it if it ever closes.
        clientConnectionChannel.closeFuture.whenComplete { _ in
            clientConnectionClosed.withLockedValue { $0 = true }
        }

        // client -> server: allowed, because the server advertised support.
        clientConnectionChannel.writeAndFlush(clientToServer, promise: nil)
        try await serverReceivedClientToServer.futureResult.get()

        // server -> client: rejected on send, because the client advertised 0.
        let serverConnectionChannel = try await serverConnectionChannelPromise.futureResult.get()
        let serverWriteResult = eventLoopGroup.any().makePromise(of: Void.self)
        serverConnectionChannel.writeAndFlush(serverToClient, promise: serverWriteResult)
        await #expect(throws: QUICError.peerDoesNotAcceptDatagrams) {
            try await serverWriteResult.futureResult.get()
        }

        // Send a second datagram client -> server to prove the connection is still open and functional.
        clientConnectionChannel.writeAndFlush(secondClientToServer, promise: nil)
        try await serverReceivedSecondClientToServer.futureResult.get()

        let clientReceived = clientReceivedDatagrams.withLockedValue { $0 }
        #expect(
            clientReceived.isEmpty,
            "server must not deliver datagrams to the client (client advertised 0)"
        )
        #expect(
            !clientConnectionClosed.withLockedValue { $0 },
            "the connection should stay open when the server sends toward a peer that advertised 0"
        )
        let errors = caughtErrors.withLockedValue { $0 }
        #expect(errors.isEmpty, "unexpected error(s) on a connection channel: \(errors)")

        try await serverChannel.close()
        try await clientChannel.close()
    }

    /// A datagram larger than the peer's advertised `max_datagram_frame_size` is rejected locally,
    /// before it reaches the transport; the connection stays open and unrelated writes still work.
    @available(anyAppleOS 27, *)
    @Test func oversizedDatagramIsDroppedAndConnectionStaysOpen() async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let loggers = getChannelLoggers()
        let host = "127.0.0.1"
        let syncSignal = ByteBuffer(string: "ready")

        // The server accepts DATAGRAM frames up to 256 bytes. The oversized payload clearly exceeds
        // that while still fitting a single QUIC packet; the small payload is comfortably under it.
        let serverMaxDatagramFrameSize = 256
        let oversizedPayload = ByteBuffer(repeating: UInt8(ascii: "x"), count: 800)
        let smallPayload = ByteBuffer(string: "small datagram")

        let serverGotSync = eventLoopGroup.any().makePromise(of: Void.self)
        // The oversized datagram is not expected to arrive.
        let serverReceivedDatagrams = NIOLockedValueBox<[ByteBuffer]>([])
        let clientReceivedSmall = eventLoopGroup.any().makePromise(of: Void.self)
        // The oversized write itself is expected to fail, before it ever reaches the transport.
        let oversizedWriteResult = eventLoopGroup.any().makePromise(of: Void.self)
        // No errors are expected on either connection channel.
        let caughtErrors = NIOLockedValueBox<[String]>([])

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.serverLogger,
            maxDatagramFrameSize: serverMaxDatagramFrameSize,
            inboundConnectionInitializer: { connectionChannel, streamCreator in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        ErrorRecordingHandler(errors: caughtErrors)
                    )
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        DatagramCapture(onDatagram: { buffer in
                            serverReceivedDatagrams.withLockedValue { $0.append(buffer) }
                            // Echo it back so the client can prove the connection still works.
                            connectionChannel.writeAndFlush(buffer, promise: nil)
                        })
                    )
                }
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        SyncSignalHandler(receivedPromise: serverGotSync)
                    )
                }
            },
            noMoreConnections: {}
        ).get()
        let serverPort = serverChannel.localAddress!.port!

        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.clientLogger
        ).get()

        let (clientConnectionChannel, streamCreator) = try await connectOutbound(
            clientChannel,
            host: host,
            port: serverPort
        ) { connectionChannel, _ in
            connectionChannel.eventLoop.makeCompletedFuture {
                try connectionChannel.pipeline.syncOperations.addHandler(ErrorRecordingHandler(errors: caughtErrors))
                try connectionChannel.pipeline.syncOperations.addHandler(
                    DatagramCapture(onDatagram: { buffer in
                        if buffer == smallPayload {
                            clientReceivedSmall.succeed()
                        }
                    })
                )
            }
        }

        // Establish the connection with a tiny sync stream before sending datagrams.
        try await performSyncHandshake(streamCreator, signal: syncSignal, serverReceived: serverGotSync)

        // Send the oversized datagram first, then a small one. The handler now knows the peer's real
        // advertised limit (256), so the oversized write is rejected locally and never reaches the
        // transport; the small one is unaffected.
        clientConnectionChannel.writeAndFlush(oversizedPayload, promise: oversizedWriteResult)
        clientConnectionChannel.writeAndFlush(smallPayload, promise: nil)

        await #expect(throws: QUICError.datagramTooLarge) {
            try await oversizedWriteResult.futureResult.get()
        }

        // The connection is proven alive if the small datagram round-trips (client -> server ->
        // client) after the oversized write was rejected.
        try await clientReceivedSmall.futureResult.get()

        let serverReceived = serverReceivedDatagrams.withLockedValue { $0 }
        #expect(
            !serverReceived.contains(oversizedPayload),
            "oversized datagram must be dropped on send, not delivered to the server"
        )
        #expect(
            serverReceived.contains(smallPayload),
            "server should receive the small datagram"
        )
        let errors = caughtErrors.withLockedValue { $0 }
        #expect(errors.isEmpty, "unexpected error(s) on a connection channel: \(errors)")

        try await serverChannel.close()
        try await clientChannel.close()
    }

    @available(anyAppleOS 27, *)
    @Test(arguments: [
        (InitialPacketSize.fixed(1200), [6]),
        (InitialPacketSize.fixed(1350), [1250, 6]),
    ])
    func serverSendsLargeDatagramOnlyWithLargerInitialPacketSize(
        serverInitialPacketSize: InitialPacketSize,
        expectedSizes: [Int]
    ) async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let loggers = getChannelLoggers()
        let host = "127.0.0.1"
        let syncSignal = ByteBuffer(string: "ready")

        let payload = ByteBuffer(repeating: UInt8(ascii: "x"), count: 1250)
        let marker = ByteBuffer(string: "marker")

        let serverReceivedSync = eventLoopGroup.any().makePromise(of: Void.self)
        let clientReceivedMarker = makePromise(of: Void.self, timeout: .seconds(5))
        let clientReceived = NIOLockedValueBox<[ByteBuffer]>([])

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.serverLogger,
            initialPacketSize: serverInitialPacketSize,
            inboundConnectionInitializer: { connectionChannel, _ in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        DatagramCapture(onDatagram: { buffer in
                            // An echo that is too large is dropped silently, the marker shows that
                            // everything that fits was delivered.
                            connectionChannel.writeAndFlush(buffer, promise: nil)
                            connectionChannel.writeAndFlush(marker, promise: nil)
                        })
                    )
                }
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        SyncSignalHandler(receivedPromise: serverReceivedSync)
                    )
                }
            },
            noMoreConnections: {}
        ).get()
        let serverPort = serverChannel.localAddress!.port!

        let clientChannel: any Channel
        do {
            clientChannel = try await createClientChannel(
                eventLoopGroup: eventLoopGroup,
                host: host,
                port: 0,
                logger: loggers.clientLogger,
                initialPacketSize: 1350
            ).get()
        } catch {
            serverReceivedSync.fail(error)
            clientReceivedMarker.fail(error)
            try? await serverChannel.close()
            throw error
        }

        do {
            let (clientConnectionChannel, streamCreator) = try await connectOutbound(
                clientChannel,
                host: host,
                port: serverPort
            ) { connectionChannel, _ in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        DatagramCapture(onDatagram: { buffer in
                            clientReceived.withLockedValue { $0.append(buffer) }
                            if buffer == marker {
                                clientReceivedMarker.succeed()
                            }
                        })
                    )
                }
            }

            try await performSyncHandshake(streamCreator, signal: syncSignal, serverReceived: serverReceivedSync)

            clientConnectionChannel.writeAndFlush(payload, promise: nil)
            try await clientReceivedMarker.futureResult.get()

            let receivedSizes = clientReceived.withLockedValue { $0.map(\.readableBytes) }
            #expect(receivedSizes == expectedSizes)

            try await serverChannel.close()
            try await clientChannel.close()
        } catch {
            serverReceivedSync.fail(error)
            clientReceivedMarker.fail(error)
            try? await serverChannel.close()
            try? await clientChannel.close()
            throw error
        }
    }

    @available(anyAppleOS 27, *)
    @Test func serverPacketSizeMatchesClientInitial() async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let loggers = getChannelLoggers()
        let host = "127.0.0.1"
        let syncSignal = ByteBuffer(string: "ready")

        let payload = ByteBuffer(repeating: UInt8(ascii: "x"), count: 1250)
        let exceedsClientInitial = ByteBuffer(repeating: UInt8(ascii: "y"), count: 1400)
        let marker = ByteBuffer(string: "marker")

        let serverReceivedSync = eventLoopGroup.any().makePromise(of: Void.self)
        let serverConnectionChannelPromise = eventLoopGroup.any().makePromise(of: (any Channel).self)
        let clientReceivedEcho = makePromise(of: Void.self, timeout: .seconds(5))
        let clientReceivedMarker = makePromise(of: Void.self, timeout: .seconds(5))
        let clientReceived = NIOLockedValueBox<[ByteBuffer]>([])

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.serverLogger,
            initialPacketSize: .matchingClientInitial(upTo: 1500),
            inboundConnectionInitializer: { connectionChannel, _ in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        DatagramCapture(onDatagram: { buffer in
                            connectionChannel.writeAndFlush(buffer, promise: nil)
                        })
                    )
                    serverConnectionChannelPromise.succeed(connectionChannel)
                }
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        SyncSignalHandler(receivedPromise: serverReceivedSync)
                    )
                }
            },
            noMoreConnections: {}
        ).get()
        let serverPort = serverChannel.localAddress!.port!

        let clientChannel: any Channel
        do {
            clientChannel = try await createClientChannel(
                eventLoopGroup: eventLoopGroup,
                host: host,
                port: 0,
                logger: loggers.clientLogger,
                initialPacketSize: 1350
            ).get()
        } catch {
            serverReceivedSync.fail(error)
            serverConnectionChannelPromise.fail(error)
            clientReceivedEcho.fail(error)
            clientReceivedMarker.fail(error)
            try? await serverChannel.close()
            throw error
        }

        do {
            let (clientConnectionChannel, streamCreator) = try await connectOutbound(
                clientChannel,
                host: host,
                port: serverPort
            ) { connectionChannel, _ in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        DatagramCapture(onDatagram: { buffer in
                            clientReceived.withLockedValue { $0.append(buffer) }
                            if buffer == payload {
                                clientReceivedEcho.succeed()
                            } else if buffer == marker {
                                clientReceivedMarker.succeed()
                            }
                        })
                    )
                }
            }

            try await performSyncHandshake(streamCreator, signal: syncSignal, serverReceived: serverReceivedSync)

            clientConnectionChannel.writeAndFlush(payload, promise: nil)
            try await clientReceivedEcho.futureResult.get()

            // Send these only once the echo arrived. SwiftNetwork currently drops datagrams after
            // filling one packet when sending them in a batch.
            let serverConnectionChannel = try await serverConnectionChannelPromise.futureResult.get()
            serverConnectionChannel.write(exceedsClientInitial, promise: nil)
            serverConnectionChannel.writeAndFlush(marker, promise: nil)
            try await clientReceivedMarker.futureResult.get()

            // The echo (1250 bytes) and the marker (6 bytes) arrive.
            // The 1400-byte datagram was silently dropped due to its size.
            let receivedSizes = clientReceived.withLockedValue { $0.map(\.readableBytes) }
            #expect(receivedSizes == [1250, 6])

            try await serverChannel.close()
            try await clientChannel.close()
        } catch {
            serverReceivedSync.fail(error)
            serverConnectionChannelPromise.fail(error)
            clientReceivedEcho.fail(error)
            clientReceivedMarker.fail(error)
            try? await serverChannel.close()
            try? await clientChannel.close()
            throw error
        }
    }

    /// Attaching a stream's flow needs no event context held, and a datagram's `channelRead` runs
    /// once the connection has released it.
    ///
    /// Unidirectional: a client's first bidirectional stream reuses the one the connection created
    /// up front, which attaches no new flow.
    @available(anyAppleOS 27, *)
    @Test func streamOpenedFromADatagramReadOpens() async throws {
        let eventLoopGroup = MultiThreadedEventLoopGroup.singleton
        let loggers = getChannelLoggers()
        let host = "127.0.0.1"
        let datagram = ByteBuffer(string: "open a stream")
        let request = ByteBuffer(string: "opened from channelRead")

        let noMoreConnectionsPromise = eventLoopGroup.any().makePromise(of: Void.self)
        let serverReceivedPromise = eventLoopGroup.any().makePromise(of: ByteBuffer.self)
        let streamOpenedPromise = eventLoopGroup.any().makePromise(of: (any Channel).self)

        let serverChannel = try await createServerChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.serverLogger,
            inboundConnectionInitializer: { connectionChannel, _ in
                connectionChannel.eventLoop.makeCompletedFuture {
                    try connectionChannel.pipeline.syncOperations.addHandler(
                        DatagramCapture(onDatagram: { connectionChannel.writeAndFlush($0, promise: nil) })
                    )
                }
            },
            inboundStreamInitializer: { streamChannel in
                streamChannel.eventLoop.makeCompletedFuture {
                    try streamChannel.pipeline.syncOperations.addHandler(
                        ResponseCapture(response: request, receivedPromise: serverReceivedPromise)
                    )
                }
            },
            noMoreConnections: {
                noMoreConnectionsPromise.succeed()
            }
        ).get()
        let serverPort = serverChannel.localAddress!.port!

        let clientChannel = try await createClientChannel(
            eventLoopGroup: eventLoopGroup,
            host: host,
            port: 0,
            logger: loggers.clientLogger
        ).get()

        let (clientConnectionChannel, _) = try await connectOutbound(
            clientChannel,
            host: host,
            port: serverPort
        ) { connectionChannel, streamCreator in
            connectionChannel.eventLoop.makeCompletedFuture {
                try connectionChannel.pipeline.syncOperations.addHandler(
                    StreamOpeningDatagramHandler(
                        streamCreator: streamCreator,
                        request: request,
                        streamOpened: streamOpenedPromise
                    )
                )
            }
        }

        // The server echoes it, and the client's handler opens the stream when the echo arrives.
        clientConnectionChannel.writeAndFlush(datagram, promise: nil)

        _ = try await streamOpenedPromise.futureResult.get()
        let serverReceived = try await serverReceivedPromise.futureResult.get()
        #expect(serverReceived == request)

        try await serverChannel.close()
        try await clientChannel.close()
        try await noMoreConnectionsPromise.futureResult.get()
    }
}

/// Opens an outbound QUIC connection on `clientChannel` to `host:port`, running
/// `connectionInitializer` on the connection channel. The client never accepts inbound streams in
/// these tests.
@available(anyAppleOS 27, *)
func connectOutbound(
    _ clientChannel: any Channel,
    host: String,
    port: Int,
    connectionInitializer: @escaping @Sendable (any Channel, QUICStreamCreator) -> EventLoopFuture<Void> = {
        connectionChannel,
        _ in connectionChannel.eventLoop.makeSucceededVoidFuture()
    }
) async throws -> (any Channel, QUICStreamCreator) {
    try await clientChannel.pipeline.handler(type: QUICHandler<QUICStreamChannels>.self).flatMap { quicHandler in
        quicHandler.createOutboundConnection(
            serverName: "\(host):\(port)",
            remoteAddress: try! .init(ipAddress: host, port: port),
            connectionInitializer: connectionInitializer,
            inboundStreamInitializer: { _ in fatalError() }
        )
    }.get()
}

/// Opens a bidirectional stream, writes `signal`, and waits for the server to report receipt via
/// `serverReceived` — a lightweight handshake proving the connection reached the connected state.
@available(anyAppleOS 27, *)
func performSyncHandshake(
    _ streamCreator: QUICStreamCreator,
    signal: ByteBuffer,
    serverReceived: EventLoopPromise<Void>
) async throws {
    let stream = try await streamCreator.createBidirectionalStream { streamInitializer in
        streamInitializer.channel.eventLoop.makeSucceededFuture(streamInitializer.channel)
    }.get()
    stream.writeAndFlush(signal, promise: nil)
    try await serverReceived.futureResult.get()
}

/// Succeeds `receivedPromise` on the first byte of stream data. Used purely as a
/// synchronization signal to prove a connection has reached the connected state.
@available(anyAppleOS 27, *)
private final class SyncSignalHandler: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer

    private let receivedPromise: EventLoopPromise<Void>

    init(receivedPromise: EventLoopPromise<Void>) {
        self.receivedPromise = receivedPromise
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        self.receivedPromise.succeed()
    }
}

/// Captures inbound QUIC datagrams delivered on the connection channel.
@available(anyAppleOS 27, *)
final class DatagramCapture: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer

    let onDatagram: @Sendable (ByteBuffer) -> Void

    init(onDatagram: @escaping @Sendable (ByteBuffer) -> Void) {
        self.onDatagram = onDatagram
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let buffer = self.unwrapInboundIn(data)
        self.onDatagram(buffer)
    }
}

/// Captures inbound QUIC datagrams delivered on the connection channel.
@available(anyAppleOS 27, *)
final class DatagramCaptureOnReadComplete: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer

    let onDatagram: @Sendable (ByteBuffer) -> Void
    var buffer: ByteBuffer? = nil

    init(onDatagram: @escaping @Sendable (ByteBuffer) -> Void) {
        self.onDatagram = onDatagram
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        self.buffer = self.unwrapInboundIn(data)
    }

    func channelReadComplete(context: ChannelHandlerContext) {
        if let buffer = self.buffer {
            self.onDatagram(buffer)
        }
    }
}

/// Sets `flag` to `true` on the first stream read.
@available(anyAppleOS 27, *)
private final class StreamReadFlagHandler: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer

    private let flag: NIOLockedValueBox<Bool>

    init(flag: NIOLockedValueBox<Bool>) {
        self.flag = flag
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        self.flag.withLockedValue { $0 = true }
    }
}

/// Echoes a fixed response once it has received the expected request bytes,
/// then closes the stream.
@available(anyAppleOS 27, *)
private final class StreamEchoHandler: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    private let expectedRequest: ByteBuffer
    private let response: ByteBuffer
    private let receivedPromise: EventLoopPromise<ByteBuffer>
    private var requestBuffer = ByteBuffer()

    init(expectedRequest: ByteBuffer, response: ByteBuffer, receivedPromise: EventLoopPromise<ByteBuffer>) {
        self.expectedRequest = expectedRequest
        self.response = response
        self.receivedPromise = receivedPromise
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        self.requestBuffer.writeImmutableBuffer(self.unwrapInboundIn(data))
        guard self.requestBuffer.readableBytes >= self.expectedRequest.readableBytes else {
            return
        }
        self.receivedPromise.succeed(self.requestBuffer)
        context.writeAndFlush(self.wrapOutboundOut(self.response), promise: nil)
        context.close(mode: .output, promise: nil)
    }
}

/// Captures the first response buffer received on a request stream.
@available(anyAppleOS 27, *)
private final class ResponseCapture: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer

    private let response: ByteBuffer
    private let receivedPromise: EventLoopPromise<ByteBuffer>
    private var responseBuffer = ByteBuffer()

    init(response: ByteBuffer, receivedPromise: EventLoopPromise<ByteBuffer>) {
        self.response = response
        self.receivedPromise = receivedPromise
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        self.responseBuffer.writeImmutableBuffer(self.unwrapInboundIn(data))
        guard self.responseBuffer.readableBytes >= self.response.readableBytes else {
            return
        }
        self.receivedPromise.succeed(self.responseBuffer)
        context.close(promise: nil)
    }
}

@available(anyAppleOS 27, *)
private final class DirectlySendADatagramHandler: ChannelOutboundHandler {
    typealias OutboundIn = ByteBuffer
    typealias OutboundOut = ByteBuffer

    private let datagramPayload: ByteBuffer
    private let eventLoopPromise: EventLoopPromise<Void>

    init(datagramPayload: ByteBuffer, eventLoopPromise: EventLoopPromise<Void>) {
        self.datagramPayload = datagramPayload
        self.eventLoopPromise = eventLoopPromise
    }

    func handlerAdded(context: ChannelHandlerContext) {
        let buffer = self.wrapOutboundOut(self.datagramPayload)
        context.writeAndFlush(buffer, promise: self.eventLoopPromise)
    }
}

/// Records any error that reaches it (thread-safe) and forwards it. `Issue.record` can't be used
/// from here — `errorCaught` runs on an event-loop thread outside the test's task, so under the
/// concurrent test execution our CI uses the issue would misattribute. Tests assert on the recorded
/// errors from their own task instead.
@available(anyAppleOS 27, *)
private final class ErrorRecordingHandler: ChannelInboundHandler {
    typealias InboundIn = Any

    let errors: NIOLockedValueBox<[String]>

    init(errors: NIOLockedValueBox<[String]>) {
        self.errors = errors
    }

    func errorCaught(context: ChannelHandlerContext, error: any Error) {
        self.errors.withLockedValue { $0.append("\(error)") }
        context.fireErrorCaught(error)
    }
}

/// Opens a unidirectional stream when a datagram arrives, from inside `channelRead`, and writes
/// `request` on it.
@available(anyAppleOS 27, *)
private final class StreamOpeningDatagramHandler: ChannelInboundHandler {
    typealias InboundIn = ByteBuffer

    private let streamCreator: QUICStreamCreator
    private let request: ByteBuffer
    private let streamOpened: EventLoopPromise<any Channel>

    init(streamCreator: QUICStreamCreator, request: ByteBuffer, streamOpened: EventLoopPromise<any Channel>) {
        self.streamCreator = streamCreator
        self.request = request
        self.streamOpened = streamOpened
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let request = self.request
        self.streamCreator.assumeIsolated().createUnidirectionalStream { parameters in
            parameters.channel.eventLoop.makeCompletedFuture {
                parameters.channel.writeAndFlush(request, promise: nil)
                return parameters.channel
            }
        }.cascade(to: self.streamOpened)
    }
}
