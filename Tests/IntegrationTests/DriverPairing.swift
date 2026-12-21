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

import Testing

@testable import NIOQUIC

/// The drivers of the client's and the server's connections in a test.
@available(anyAppleOS 27, *)
struct DriverPairing: Hashable, Sendable, CustomTestStringConvertible {
    var client: QUICConnectionDriver
    var server: QUICConnectionDriver

    /// Both sides on the driver a `QUICHandler` uses by default.
    static var `default`: Self {
        Self(client: .default, server: .default)
    }

    /// Every pairing to run a test on, the mixed ones included: they check that the drivers interoperate.
    static var all: [Self] {
        [
            Self(client: .swiftNetwork, server: .swiftNetwork),
            Self(client: .standalone, server: .standalone),
            Self(client: .swiftNetwork, server: .standalone),
            Self(client: .standalone, server: .swiftNetwork),
        ]
    }

    /// Whether either side runs on the standalone driver.
    var involvesStandalone: Bool {
        self.client == .standalone || self.server == .standalone
    }

    var testDescription: String {
        "client: \(self.client), server: \(self.server)"
    }
}
