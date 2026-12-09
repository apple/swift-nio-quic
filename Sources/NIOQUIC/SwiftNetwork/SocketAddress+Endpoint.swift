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
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork

#if canImport(Glibc)
import Glibc
#elseif canImport(Android)
import Android
#elseif canImport(Musl)
import Musl
#elseif canImport(Darwin)
import Darwin
#endif

@available(anyAppleOS 27, *)
extension SocketAddress {
    /// Returns an `Endpoint` created from this `SocketAddress`.
    func toEndpoint() -> Endpoint {
        switch self {
        case .v4(let addr):
            precondition(self.port != nil)
            return Endpoint(
                address: SwiftNetwork.IPv4Address(UInt32(addr.address.sin_addr.s_addr)),
                port: UInt16(self.port!)
            )
        case .v6(let addr):
            precondition(self.port != nil)
            let tuple = withUnsafeBytes(of: addr.address.sin6_addr) {
                $0.loadUnaligned(as: (UInt32, UInt32, UInt32, UInt32).self)
            }
            return Endpoint(address: SwiftNetwork.IPv6Address(tuple), port: UInt16(self.port!))
        case .unixDomainSocket(_):
            // TODO: We would like to have an initializer for `sockaddr_un`.
            // The URL endpoint initializer requires an URL and recognizes it as a UNIX URL if it starts
            // with {https,http,wss,ws}+unix. IIRC unix domain socket URLs are not well defined. As such,
            // we would like to create an Endpoint containing an AddressEndpoint with a unix AddressEndpointType.
            fatalError("Unix domain sockets are not supported.")
        }
    }

    /// Returns an `AddressEndpoint` created from this `SocketAddress`.
    func toAddressEndpoint() -> AddressEndpoint {
        let endpoint = self.toEndpoint()
        switch endpoint.type {
        case .address(let addressEndpoint):
            return addressEndpoint
        default:
            // All `SocketAddresses` should result in an endpoint with an underlying `.address` type
            preconditionFailure("Unexpected endpoint type")
        }
    }

    /// The address and port of this `SocketAddress` in SwiftNetwork's terms, which is how SwiftNetwork tells paths
    /// apart. Unlike ``toAddressEndpoint()``, this doesn't allocate an `Endpoint`.
    var addressEndpointType: AddressEndpoint.AddressEndpointType {
        switch self {
        case .v4(let addr):
            precondition(self.port != nil)
            return .v4(SwiftNetwork.IPv4Address(UInt32(addr.address.sin_addr.s_addr)), UInt16(self.port!))
        case .v6(let addr):
            precondition(self.port != nil)
            let tuple = withUnsafeBytes(of: addr.address.sin6_addr) {
                $0.loadUnaligned(as: (UInt32, UInt32, UInt32, UInt32).self)
            }
            // Match SwiftNetwork's `AddressEndpoint`: Represent IPv4-mapped address via an IPv4 address.
            if tuple.0 == 0, tuple.1 == 0, tuple.2 == UInt32(0x0000_ffff).bigEndian {
                return .v4(SwiftNetwork.IPv4Address(tuple.3), UInt16(self.port!))
            }
            return .v6(SwiftNetwork.IPv6Address(tuple), UInt16(self.port!))
        case .unixDomainSocket(_):
            fatalError("Unix domain sockets are not supported.")
        }
    }
}
