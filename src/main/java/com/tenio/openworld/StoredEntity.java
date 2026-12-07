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

/**
 * Durable game entity snapshot. The application defines the payload format and schema version.
 *
 * @param entityId globally unique positive entity identifier within the world
 * @param zoneId   current durable owner zone
 * @param revision positive optimistic version
 * @param payload  state bytes, defensively copied
 */
public record StoredEntity(long entityId, String zoneId, long revision, byte[] payload) {

    /**
     * Creates a snapshot and takes a defensive copy of its payload.
     *
     * @throws IllegalArgumentException if the entity identity or version is invalid
     */
    public StoredEntity {
        WorldIdentifiers.requireId(zoneId);
        if (entityId <= 0 || revision <= 0) {
            throw new IllegalArgumentException("Expected a positive entity ID and revision");
        }
        payload = Objects.requireNonNull(payload, "payload").clone();
    }

    /**
     * Copies the stored snapshot bytes.
     *
     * @return defensive copy
     */
    @Override
    public byte[] payload() {
        return payload.clone();
    }
}
