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

/// The implementation that drives a QUIC connection.
@available(anyAppleOS 27, *)
enum QUICConnectionDriver: Hashable, Sendable {
    /// SwiftNetwork's QUIC, attached to SwiftNetwork's protocol stack: ``SwiftNetworkQUICConnection``.
    case swiftNetwork

    /// The driver a ``QUICHandler`` uses for its connections unless told otherwise.
    static var `default`: Self {
        .swiftNetwork
    }
}
