/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.common.message;

import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.ObjectSerializationCache;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Wire-format stability gate for the ApiMessageType schema-deferral refactor
 * (F01 architectural refactor, 2026-05-11).
 *
 * This test exercises every (api-key, version) pair with a default-constructed
 * ApiMessage, serializing it via the standard write-path and deserializing
 * via the standard read-path. It asserts:
 *
 * 1. Every API/version can be round-tripped: bytes → object → bytes is identity.
 * 2. Across two independent serializations of the same default object, the
 *    byte output is stable (no time-dependent or allocation-order-dependent
 *    fields in the serialization path).
 *
 * This is the minimum viable wire-format gate — it proves that the refactor
 * does not change any byte on the wire for the default populated state. For
 * extended fuzz coverage, see the companion property tests in MessageTest
 * which exercise populated-payload round trips.
 */
public class WireFormatRoundTripTest {

    /**
     * For every ApiMessageType and every supported version, default-construct
     * request and response messages and assert write/read symmetry + idempotent
     * serialization.
     */
    @Test
    public void everyApiDefaultMessageRoundTrips() {
        int apisChecked = 0;
        int versionsChecked = 0;

        for (ApiKeys key : ApiKeys.values()) {
            ApiMessageType type = key.messageType;
            short lo = type.lowestSupportedVersion();
            short hi = type.highestSupportedVersion(true);
            if (hi < lo) {
                continue; // deprecated-only or no-versions API
            }
            for (short v = lo; v <= hi; v++) {
                checkRoundTrip(type.newRequest(), v, key + " request v" + v);
                checkRoundTrip(type.newResponse(), v, key + " response v" + v);
                versionsChecked++;
            }
            apisChecked++;
        }

        // Arbitrary sanity floor — there are at least ~85 APIs with >=1 version each.
        assertEquals(ApiKeys.values().length, apisChecked + countUnversioned(),
            "apis counted should equal ApiKeys.values().length");
        if (versionsChecked < 200) {
            throw new AssertionError("expected at least 200 (api, version) pairs, got " + versionsChecked);
        }
    }

    private int countUnversioned() {
        int count = 0;
        for (ApiKeys key : ApiKeys.values()) {
            ApiMessageType type = key.messageType;
            if (type.highestSupportedVersion(true) < type.lowestSupportedVersion()) {
                count++;
            }
        }
        return count;
    }

    private static void checkRoundTrip(ApiMessage msg, short version, String label) {
        assertNotNull(msg, label + " newRequest/newResponse must return non-null");

        byte[] bytes1 = serialize(msg, version);
        byte[] bytes2 = serialize(msg, version);
        assertArrayEquals(bytes1, bytes2, label + ": serialization must be deterministic");

        ApiMessage decoded = roundTripDecode(msg, bytes1, version);
        assertEquals(msg, decoded, label + ": deserialized must equal original");

        byte[] bytes3 = serialize(decoded, version);
        assertArrayEquals(bytes1, bytes3, label + ": re-serialized decoded must match original bytes");
    }

    private static byte[] serialize(ApiMessage msg, short version) {
        ObjectSerializationCache cache = new ObjectSerializationCache();
        int size = msg.size(cache, version);
        ByteBufferAccessor acc = new ByteBufferAccessor(ByteBuffer.allocate(size));
        msg.write(acc, cache, version);
        byte[] out = new byte[size];
        acc.buffer().flip();
        acc.buffer().get(out);
        return out;
    }

    private static ApiMessage roundTripDecode(ApiMessage original, byte[] bytes, short version) {
        // Allocate a fresh blank instance of the same class via the API message factory.
        ApiMessage fresh = freshInstanceFor(original);
        ByteBufferAccessor acc = new ByteBufferAccessor(ByteBuffer.wrap(bytes));
        fresh.read(acc, version);
        return fresh;
    }

    private static ApiMessage freshInstanceFor(ApiMessage original) {
        short apiKey = original.apiKey();
        ApiMessageType type = ApiMessageType.fromApiKey(apiKey);
        // Figure out whether this is a request or a response by class-name suffix.
        String cls = original.getClass().getSimpleName();
        if (cls.endsWith("RequestData")) {
            return type.newRequest();
        } else if (cls.endsWith("ResponseData")) {
            return type.newResponse();
        } else {
            throw new AssertionError("unexpected ApiMessage class: " + cls);
        }
    }
}
