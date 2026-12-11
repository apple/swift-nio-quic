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

@_spi(CustomByteBufferAllocator) public import NIOCore
@_spi(Essentials) @_spi(ProtocolProvider) import SwiftNetwork

extension NIOCore.ByteBuffer {
    @inlinable
    internal mutating func withUnsafeMutableReadableBytesWithStorageManagement2<T>(
        _ body: (UnsafeMutableRawBufferPointer, AnyObject) throws -> T
    ) rethrows -> T {
        try self.withUnsafeReadableBytesWithStorageManagement { ptr, owner in
            let _ = owner.retain()
            let unwrappedOwner = owner.takeRetainedValue()
            return try body(UnsafeMutableRawBufferPointer(mutating: ptr), unwrappedOwner)
        }
    }
}

@available(anyAppleOS 27, *)
extension Frame {
    /// The frames returned by Swift QUIC were created in `QUICConnectionPath.getDatagramsToSend`. They all hold
    /// the same buffer type and a pointer to allocated memory. Any other buffer type is unexpected and a logic error. To take ownership
    /// of the buffer type, ByteBuffer requires the pointer, the offest to start reading and the length of the readable section.
    ///
    /// Replacing the buffer with .empty disables automatic cleanup of the underlying memory in `frame.finalize(_:)`.
    mutating func takeOwnershipOfCustomFinalizerBuffer()
        -> (bufferPointer: UnsafeMutableRawBufferPointer, readerOffset: Int, writerOffset: Int)?
    {
        guard
            let readerAddress = self.span?.withUnsafeBufferPointer({ ptr -> UnsafeRawPointer? in
                guard let baseAddress = ptr.baseAddress else {
                    return nil
                }
                return UnsafeRawPointer(baseAddress)
            })
        else {
            return nil
        }

        var result: (bufferPointer: UnsafeMutableRawBufferPointer, readerOffset: Int, writerOffset: Int)? = nil
        switch self.buffer {
        case .empty:
            return result
        case .bytes:
            return result
        case .customOwner:
            return result
        case .customFinalizer(let bufferPointer, _):
            guard let baseAddress = bufferPointer.baseAddress else {
                return result
            }
            // Reader offset is the distance between buffer start and span start.
            let readerOffset = readerAddress - UnsafeRawPointer(baseAddress)
            let writerOffset = readerOffset + self.unclaimedLength
            result = (bufferPointer, readerOffset, writerOffset)
        }

        // The frame no longer owns the buffer. Take away its reference.
        self.buffer = .empty
        return result
    }
}
