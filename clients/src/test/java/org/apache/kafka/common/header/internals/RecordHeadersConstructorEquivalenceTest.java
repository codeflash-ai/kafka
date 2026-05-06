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

package org.apache.kafka.common.header.internals;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Contract coverage for the three RecordHeaders constructors. This is
 * intended to lock behavior across the no-op fast-path refactor for
 * the empty Header[] case that CompletedFetch.parseRecord and
 * ShareCompletedFetch.parseRecord hit on every Kafka record.
 */
public class RecordHeadersConstructorEquivalenceTest {

    @Test
    public void testDefaultConstructorIsEmptyAndMutable() {
        RecordHeaders rh = new RecordHeaders();
        assertFalse(rh.iterator().hasNext());
        // Must be mutable — Streams code paths rely on this.
        rh.add(new RecordHeader("x", new byte[] {1}));
        assertEquals("x", rh.iterator().next().key());
    }

    @Test
    public void testArrayConstructorNullIsEmptyAndMutable() {
        RecordHeaders rh = new RecordHeaders((Header[]) null);
        assertFalse(rh.iterator().hasNext());
        rh.add(new RecordHeader("x", new byte[] {1}));
        assertEquals("x", rh.iterator().next().key());
    }

    @Test
    public void testArrayConstructorEmptyIsEmptyAndMutable() {
        RecordHeaders rh = new RecordHeaders(new Header[0]);
        assertFalse(rh.iterator().hasNext());
        rh.add(new RecordHeader("x", new byte[] {1}));
        assertEquals("x", rh.iterator().next().key());
    }

    @Test
    public void testArrayConstructorSingleHeader() {
        RecordHeader h = new RecordHeader("k", new byte[] {1, 2});
        RecordHeaders rh = new RecordHeaders(new Header[] {h});
        Iterator<Header> it = rh.iterator();
        assertTrue(it.hasNext());
        assertSame(h, it.next());
        assertFalse(it.hasNext());
        rh.add(new RecordHeader("k2", new byte[] {3}));
        List<Header> collected = new ArrayList<>();
        rh.iterator().forEachRemaining(collected::add);
        assertEquals(2, collected.size());
        assertEquals("k", collected.get(0).key());
        assertEquals("k2", collected.get(1).key());
    }

    @Test
    public void testArrayConstructorManyHeadersPreservesOrder() {
        Header[] arr = new Header[10];
        for (int i = 0; i < 10; i++) {
            arr[i] = new RecordHeader("h" + i, new byte[] {(byte) i});
        }
        RecordHeaders rh = new RecordHeaders(arr);
        List<Header> collected = new ArrayList<>();
        rh.iterator().forEachRemaining(collected::add);
        assertEquals(10, collected.size());
        for (int i = 0; i < 10; i++) {
            assertSame(arr[i], collected.get(i));
        }
    }

    @Test
    public void testArrayConstructorNullElementRejected() {
        Header[] arr = new Header[] {
            new RecordHeader("h0", new byte[] {0}),
            null,
            new RecordHeader("h2", new byte[] {2})
        };
        assertThrows(NullPointerException.class, () -> new RecordHeaders(arr));
    }

    @Test
    public void testIterableConstructorNullIsEmpty() {
        RecordHeaders rh = new RecordHeaders((Iterable<Header>) null);
        assertFalse(rh.iterator().hasNext());
    }

    @Test
    public void testIterableConstructorFromList() {
        Header a = new RecordHeader("a", new byte[] {1});
        Header b = new RecordHeader("b", new byte[] {2});
        List<Header> list = Arrays.asList(a, b);
        RecordHeaders rh = new RecordHeaders(list);
        Iterator<Header> it = rh.iterator();
        assertSame(a, it.next());
        assertSame(b, it.next());
        assertFalse(it.hasNext());
    }

    @Test
    public void testIterableConstructorFromAnotherRecordHeaders() {
        RecordHeaders source = new RecordHeaders();
        source.add(new RecordHeader("a", new byte[] {1}));
        source.add(new RecordHeader("b", new byte[] {2}));
        RecordHeaders copy = new RecordHeaders(source);
        // Copy must be independent: mutating source after copy must not
        // affect copy.
        source.add(new RecordHeader("c", new byte[] {3}));
        List<Header> collected = new ArrayList<>();
        copy.iterator().forEachRemaining(collected::add);
        assertEquals(2, collected.size());
        assertEquals("a", collected.get(0).key());
        assertEquals("b", collected.get(1).key());
    }

    @Test
    public void testIterableConstructorNullElementRejected() {
        List<Header> list = new ArrayList<>();
        list.add(new RecordHeader("a", new byte[] {1}));
        list.add(null);
        assertThrows(NullPointerException.class, () -> new RecordHeaders(list));
    }

    @Test
    public void testLastHeaderAfterArrayConstruction() {
        RecordHeaders rh = new RecordHeaders(new Header[] {
            new RecordHeader("k", new byte[] {1}),
            new RecordHeader("k", new byte[] {2}),
            new RecordHeader("other", new byte[] {9})
        });
        Header last = rh.lastHeader("k");
        assertEquals(2, last.value()[0]);
        assertNull(rh.lastHeader("missing"));
    }

    @Test
    public void testToArrayRoundtripEmpty() {
        RecordHeaders rh = new RecordHeaders(new Header[0]);
        Header[] back = rh.toArray();
        assertEquals(0, back.length);
    }

    @Test
    public void testToArrayRoundtripNonEmpty() {
        Header[] arr = new Header[] {
            new RecordHeader("a", new byte[] {1}),
            new RecordHeader("b", new byte[] {2})
        };
        RecordHeaders rh = new RecordHeaders(arr);
        Header[] back = rh.toArray();
        assertEquals(2, back.length);
        assertEquals("a", back[0].key());
        assertEquals("b", back[1].key());
    }

    @Test
    public void testAsHeadersInterface() {
        Headers h = new RecordHeaders(new Header[] {new RecordHeader("k", new byte[]{1})});
        Iterator<Header> it = h.iterator();
        assertTrue(it.hasNext());
        assertEquals("k", it.next().key());
    }
}
