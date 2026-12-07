/*
The MIT License

Copyright (c) 2016-2026 kong <congcoi123@gmail.com>

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE.
*/

package com.tenio.openworld;

import java.util.Objects;
import java.util.UUID;

/**
 * An application-authorized handoff of a quiesced entity. Retain the same request for retries.
 *
 * @param requestId        idempotency key
 * @param source           source zone lease
 * @param targetZone       server-selected destination zone
 * @param entityId         durable entity identifier
 * @param expectedRevision last known persisted entity version
 * @param payload          complete destination snapshot captured after source input has stopped
 */
public record TransferRequest(
        UUID requestId,
        ZoneLease source,
        String targetZone,
        long entityId,
        long expectedRevision,
        byte[] payload) {

    /**
     * Creates a request and copies its payload.
     *
     * @throws IllegalArgumentException if the ownership or version is invalid
     */
    public TransferRequest {
        Objects.requireNonNull(requestId, "requestId");
        Objects.requireNonNull(source, "source");
        WorldIdentifiers.requireId(targetZone);
        if (source.zoneId().equals(targetZone) || entityId <= 0 || expectedRevision <= 0) {
            throw new IllegalArgumentException("Invalid transfer identity");
        }
        payload = Objects.requireNonNull(payload, "payload").clone();
    }

    /**
     * Copies the handoff snapshot.
     *
     * @return defensive copy
     */
    @Override
    public byte[] payload() {
        return payload.clone();
    }
}
