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

import org.apache.kafka.common.protocol.types.Schema;
import org.apache.kafka.common.protocol.types.Type;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.kafka.common.protocol.types.Type.BYTES;
import static org.apache.kafka.common.protocol.types.Type.COMPACT_BYTES;
import static org.apache.kafka.common.protocol.types.Type.COMPACT_NULLABLE_BYTES;
import static org.apache.kafka.common.protocol.types.Type.COMPACT_NULLABLE_RECORDS;
import static org.apache.kafka.common.protocol.types.Type.COMPACT_RECORDS;
import static org.apache.kafka.common.protocol.types.Type.NULLABLE_BYTES;
import static org.apache.kafka.common.protocol.types.Type.NULLABLE_RECORDS;
import static org.apache.kafka.common.protocol.types.Type.RECORDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Correctness-equivalence test for the ApiMessageType schema-deferral refactor.
 *
 * Establishes two behavioral contracts preserved by the refactor:
 *
 * 1. {@link ApiMessageType#requestSchemas()} and {@link #responseSchemas()}
 *    return stable non-null Schema[] arrays, just as before.
 *
 * 2. {@link ApiMessageType#retainsBufferReference()} (the generator-precomputed
 *    boolean) exactly matches the runtime schema-walk answer that
 *    {@link org.apache.kafka.common.protocol.ApiKeys} previously computed at
 *    enum class-init time.
 */
public class ApiMessageTypeLazyLoadTest {

    @Test
    public void requestSchemasAreNonNullAndStable() {
        for (ApiMessageType type : ApiMessageType.values()) {
            Schema[] first = type.requestSchemas();
            Schema[] second = type.requestSchemas();
            assertNotNull(first, type + " requestSchemas must not be null");
            assertSame(first, second, type + " requestSchemas must be stable across calls");
        }
    }

    @Test
    public void responseSchemasAreNonNullAndStable() {
        for (ApiMessageType type : ApiMessageType.values()) {
            Schema[] first = type.responseSchemas();
            Schema[] second = type.responseSchemas();
            assertNotNull(first, type + " responseSchemas must not be null");
            assertSame(first, second, type + " responseSchemas must be stable across calls");
        }
    }

    @Test
    public void retainsBufferReferenceMatchesRuntimeSchemaWalk() {
        for (ApiMessageType type : ApiMessageType.values()) {
            boolean runtimeAnswer = runtimeRetainsBufferReference(type.requestSchemas());
            assertEquals(runtimeAnswer, type.retainsBufferReference(),
                type + ": generator-computed retainsBufferReference()="
                    + type.retainsBufferReference()
                    + " disagrees with runtime schema-walk answer=" + runtimeAnswer);
        }
    }

    @Test
    public void requestAndResponseSchemaLengthsMatch() {
        for (ApiMessageType type : ApiMessageType.values()) {
            assertEquals(type.requestSchemas().length, type.responseSchemas().length,
                type + " request and response schema counts must match");
        }
    }

    @Test
    public void allEnumValuesHaveValidApiKeys() {
        for (ApiMessageType type : ApiMessageType.values()) {
            assertTrue(type.apiKey() >= 0, type + " apiKey must be non-negative");
            assertSame(type, ApiMessageType.fromApiKey(type.apiKey()),
                type + " fromApiKey round-trip must return identity");
        }
    }

    /**
     * Reference implementation: the runtime schema-walk answer that
     * ApiKeys previously computed at enum-init time.
     */
    private static boolean runtimeRetainsBufferReference(Schema[] requestSchemas) {
        for (Schema schema : requestSchemas) {
            if (schema == null) {
                continue;
            }
            AtomicBoolean hit = new AtomicBoolean(false);
            schema.walk(new Schema.Visitor() {
                @Override
                public void visit(Type field) {
                    boolean isBytesType = field == BYTES || field == NULLABLE_BYTES
                        || field == COMPACT_BYTES || field == COMPACT_NULLABLE_BYTES;
                    boolean isRecordsType = field == RECORDS || field == NULLABLE_RECORDS
                        || field == COMPACT_RECORDS || field == COMPACT_NULLABLE_RECORDS;
                    if (isBytesType || isRecordsType) {
                        hit.set(true);
                    }
                }
            });
            if (hit.get()) {
                return true;
            }
        }
        return false;
    }
}
