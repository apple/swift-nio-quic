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

#if DEBUG
#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Musl)
import Musl
#elseif canImport(Android)
import Android
#endif
#endif

/// The implementation that drives a QUIC connection.
@available(anyAppleOS 27, *)
enum QUICConnectionDriver: Hashable, Sendable {
    /// SwiftNetwork's QUIC, attached to SwiftNetwork's protocol stack: ``SwiftNetworkQUICConnection``.
    case swiftNetwork
    /// SwiftNetwork's QUIC, driven through its standalone API: ``StandaloneQUICDriver``.
    case standalone

    /// The driver a ``QUICHandler`` uses for its connections unless told otherwise.
    ///
    /// In debug builds, the `NIOQUIC_DRIVER` environment variable (`swift-network` or `standalone`)
    /// overrides it, so that a whole test suite can run on one driver.
    static var `default`: Self {
        #if DEBUG
        if let environmentDefault = Self.environmentDefault {
            return environmentDefault
        }
        #endif
        return .swiftNetwork
    }

    #if DEBUG
    private static let environmentDefault: Self? = {
        guard let value = getenv("NIOQUIC_DRIVER") else {
            return nil
        }
        switch String(cString: value) {
        case "swift-network":
            return .swiftNetwork
        case "standalone":
            return .standalone
        default:
            return nil
        }
    }()
    #endif

    /// The driver a connection with `configuration` runs on: this one, unless it is
    /// ``standalone`` and can't serve the configuration yet, in which case ``swiftNetwork``.
    func resolved(for configuration: QUICConfiguration, usesStreamTable: Bool) -> Self {
        switch self {
        case .swiftNetwork:
            return .swiftNetwork
        case .standalone:
            return Self.standaloneSupports(configuration, usesStreamTable: usesStreamTable) ? .standalone : .swiftNetwork
        }
    }

    /// Whether ``standalone`` can serve a connection with `configuration`: only one whose streams run
    /// on a stream table, which sends no Retry and writes no qlog.
    static func standaloneSupports(_ configuration: QUICConfiguration, usesStreamTable: Bool) -> Bool {
        usesStreamTable && !configuration.sendRetry && configuration.qLogConfiguration == nil
    }
}
