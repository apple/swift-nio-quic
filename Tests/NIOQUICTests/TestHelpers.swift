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
import NIOCore
import Synchronization
import XCTest

enum TestResources {
    static let goodTestCertificatePath: String = Bundle.module.url(forResource: "testcert", withExtension: "pem")!.path

    static let goodTestCertificateKeyPath: String = Bundle.module.url(forResource: "testkey", withExtension: "pem")!
        .path

    static let testPrivateKeyPath: String = Bundle.module.url(forResource: "privateKey", withExtension: "der")!
        .path

    static let testPublicKeyPath: String = Bundle.module.url(forResource: "publicKey", withExtension: "der")!
        .path
}

extension XCTestCase {
    static let goodTestCertificatePath: String = TestResources.goodTestCertificatePath
    static let goodTestCertificateKeyPath: String = TestResources.goodTestCertificateKeyPath
    static let testPrivateKeyPath: String = TestResources.testPrivateKeyPath
    static let testPublicKeyPath: String = TestResources.testPublicKeyPath
}

@available(macOS 15, iOS 18, tvOS 18, watchOS 11, visionOS 2, *)
final class Counter: Sendable {
    private let value = Atomic<Int>(0)

    @discardableResult
    func increment() -> Int {
        self.value.wrappingAdd(1, ordering: .sequentiallyConsistent).newValue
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
