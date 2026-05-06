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

package org.apache.kafka.common.utils.internals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * Contract coverage for {@link BufferSupplier} used to gate any
 * allocation-reduction refactor of DefaultSupplier. The contract:
 * <ul>
 *   <li>get(size) returns a buffer with capacity exactly {@code size}.</li>
 *   <li>A released buffer is returned by a subsequent get(size) call for
 *       the same size (when present in the cache).</li>
 *   <li>release clears the buffer (position=0, limit=capacity).</li>
 *   <li>Multiple buffers of the same size, when released, are all available
 *       to subsequent get(size) calls.</li>
 *   <li>Buffers of different sizes are tracked independently.</li>
 *   <li>close() releases all cached buffers (subsequent get(size) allocates fresh).</li>
 *   <li>NO_CACHING never reuses buffers — every get allocates a fresh one.</li>
 * </ul>
 */
public class BufferSupplierEquivalenceTest {

    @ParameterizedTest
    @ValueSource(ints = {1, 64, 1024, 65536})
    public void testGetReturnsExactCapacity(int size) {
        BufferSupplier supplier = BufferSupplier.create();
        ByteBuffer buf = supplier.get(size);
        assertNotNull(buf);
        assertEquals(size, buf.capacity());
        assertEquals(0, buf.position());
        assertEquals(size, buf.limit());
        supplier.close();
    }

    @Test
    public void testGetAfterReleaseReusesSameInstance() {
        BufferSupplier supplier = BufferSupplier.create();
        ByteBuffer first = supplier.get(4096);
        first.putInt(0xDEADBEEF).putInt(0xCAFEBABE);
        supplier.release(first);
        ByteBuffer reused = supplier.get(4096);
        assertSame(first, reused, "get should return the last-released buffer of matching size");
        assertEquals(0, reused.position(), "release must clear position");
        assertEquals(4096, reused.limit(), "release must reset limit to capacity");
        supplier.close();
    }

    @Test
    public void testMultipleReleasedBuffersAllReusable() {
        BufferSupplier supplier = BufferSupplier.create();
        ByteBuffer a = supplier.get(1024);
        ByteBuffer b = supplier.get(1024);
        ByteBuffer c = supplier.get(1024);
        assertNotSame(a, b);
        assertNotSame(b, c);
        assertNotSame(a, c);
        supplier.release(a);
        supplier.release(b);
        supplier.release(c);
        // All three should come back (order unspecified) from the cache before a
        // fresh allocation is required.
        ByteBuffer r1 = supplier.get(1024);
        ByteBuffer r2 = supplier.get(1024);
        ByteBuffer r3 = supplier.get(1024);
        // Three instances, all equal to one of {a,b,c}
        java.util.IdentityHashMap<ByteBuffer, Boolean> expected = new java.util.IdentityHashMap<>();
        expected.put(a, true);
        expected.put(b, true);
        expected.put(c, true);
        assertNotNull(expected.remove(r1));
        assertNotNull(expected.remove(r2));
        assertNotNull(expected.remove(r3));
        supplier.close();
    }

    @Test
    public void testDifferentSizesTrackedIndependently() {
        BufferSupplier supplier = BufferSupplier.create();
        ByteBuffer small = supplier.get(128);
        ByteBuffer medium = supplier.get(1024);
        ByteBuffer large = supplier.get(65536);
        supplier.release(small);
        supplier.release(medium);
        supplier.release(large);

        // get(size) should return the buffer of that specific size.
        ByteBuffer rLarge  = supplier.get(65536);
        ByteBuffer rMedium = supplier.get(1024);
        ByteBuffer rSmall  = supplier.get(128);
        assertSame(large, rLarge);
        assertSame(medium, rMedium);
        assertSame(small, rSmall);
        supplier.close();
    }

    @Test
    public void testCloseDropsCachedBuffers() {
        BufferSupplier supplier = BufferSupplier.create();
        ByteBuffer first = supplier.get(4096);
        supplier.release(first);
        supplier.close();
        // After close, get must return a fresh buffer (not the previously cached one).
        ByteBuffer afterClose = supplier.get(4096);
        assertNotSame(first, afterClose);
        assertEquals(4096, afterClose.capacity());
        supplier.close();
    }

    @Test
    public void testGetWithoutPriorReleaseAllocatesFresh() {
        BufferSupplier supplier = BufferSupplier.create();
        ByteBuffer a = supplier.get(1024);
        ByteBuffer b = supplier.get(1024);
        assertNotSame(a, b, "Without release in between, each get must allocate a fresh buffer");
        supplier.close();
    }

    @Test
    public void testReleaseClearsResidualState() {
        BufferSupplier supplier = BufferSupplier.create();
        ByteBuffer buf = supplier.get(512);
        buf.position(100);
        buf.limit(200);
        supplier.release(buf);
        ByteBuffer reused = supplier.get(512);
        assertSame(buf, reused);
        assertEquals(0, reused.position());
        assertEquals(512, reused.limit());
        supplier.close();
    }

    @Test
    public void testNoCachingNeverReuses() {
        BufferSupplier noCache = BufferSupplier.NO_CACHING;
        ByteBuffer a = noCache.get(1024);
        noCache.release(a);
        ByteBuffer b = noCache.get(1024);
        assertNotSame(a, b, "NO_CACHING must not reuse");
        assertEquals(1024, b.capacity());
    }

    @Test
    public void testSizeMismatchDoesNotReuse() {
        // Release a 1024-byte buffer; request a 2048-byte buffer.
        // The 1024 buffer must NOT be returned (capacity mismatch would violate
        // the get contract).
        BufferSupplier supplier = BufferSupplier.create();
        ByteBuffer cached = supplier.get(1024);
        supplier.release(cached);
        ByteBuffer fresh = supplier.get(2048);
        assertNotSame(cached, fresh);
        assertEquals(2048, fresh.capacity());
        supplier.close();
    }

    @Test
    public void testInterleavedGetReleaseSingleSize() {
        // Common steady-state pattern: get-release-get-release-... for the
        // same size. Must always return the last-released buffer.
        BufferSupplier supplier = BufferSupplier.create();
        ByteBuffer first = supplier.get(65536);
        for (int i = 0; i < 100; i++) {
            supplier.release(first);
            ByteBuffer next = supplier.get(65536);
            assertSame(first, next, "iteration " + i + ": buffer should be reused");
            first = next;
        }
        supplier.close();
    }
}
