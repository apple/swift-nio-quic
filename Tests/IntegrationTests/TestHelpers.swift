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
import NIOEmbedded
import Synchronization
import Testing

/// Have a `NIOAsyncTestingChannel` send data to another until it makes no forward progress.
func deliverAllBytes(
    from source: NIOAsyncTestingChannel,
    to destination: NIOAsyncTestingChannel,
    sourceLocation: SourceLocation = #_sourceLocation
) async throws {
    var operated: Bool

    func readBytesFromChannel(
        _ channel: NIOAsyncTestingChannel
    ) async -> NIOCore.AddressedEnvelope<NIOCore.ByteBuffer>? {
        try? await assertNoThrowWithValue(
            await channel.readOutbound(as: NIOCore.AddressedEnvelope<NIOCore.ByteBuffer>.self),
            sourceLocation: sourceLocation
        )
    }

    repeat {
        operated = false
        if let data = await readBytesFromChannel(source) {
            operated = true
            try await assertNoThrow(try await destination.writeInbound(data), sourceLocation: sourceLocation)
        }
    } while operated
}

// taken from swift-nio-http2
func assertNoThrow<T>(
    _ body: @autoclosure () async throws -> T,
    defaultValue: T? = nil,
    message: String? = nil,
    sourceLocation: SourceLocation = #_sourceLocation
) async throws {
    do {
        try await _ = body()
    } catch {
        Issue.record(
            "\(message.map { $0 + ": " } ?? "")unexpected error \(error) thrown",
            sourceLocation: sourceLocation
        )
        throw error
    }
}

// taken from swift-nio-http2
func assertNoThrowWithValue<T>(
    _ body: @autoclosure () async throws -> T,
    defaultValue: T? = nil,
    message: String? = nil,
    sourceLocation: SourceLocation = #_sourceLocation
) async throws -> T {
    do {
        return try await body()
    } catch {
        Issue.record(
            "\(message.map { $0 + ": " } ?? "")unexpected error \(error) thrown",
            sourceLocation: sourceLocation
        )
        if let defaultValue = defaultValue {
            return defaultValue
        } else {
            throw error
        }
    }
}

@available(macOS 15, iOS 18, tvOS 18, watchOS 11, visionOS 2, *)
final class Counter: Sendable {
    private let value = Atomic<Int>(0)

    @discardableResult
    func increment() -> Int {
        self.value.wrappingAdd(1, ordering: .sequentiallyConsistent).newValue
    }

    @discardableResult
    func decrement() -> Int {
        self.value.wrappingSubtract(1, ordering: .sequentiallyConsistent).newValue
    }

    func load() -> Int {
        self.value.load(ordering: .sequentiallyConsistent)
    }
}

/// Waits up to `timeout` for `channel` to close, reporting whether it did.
@available(macOS 13, iOS 16, tvOS 16, watchOS 9, *)
func trackChannelClose(of channel: any Channel, within timeout: Duration) async throws -> Bool {
    let eventLoop = channel.eventLoop
    let promise = eventLoop.makePromise(of: Bool.self)
    let timeoutTask = eventLoop.scheduleTask(in: TimeAmount(timeout)) {
        promise.succeed(false)
    }
    channel.closeFuture.whenComplete { _ in
        timeoutTask.cancel()
        promise.succeed(true)
    }
    return try await promise.futureResult.get()
}
