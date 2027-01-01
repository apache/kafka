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
package org.apache.kafka.clients.consumer.internals;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

public class CachedSupplierTest {

    private static <T> CachedSupplier<T> cachedSupplier(AtomicInteger calls, Supplier<T> factory) {
        return new CachedSupplier<>() {
            @Override
            protected T create() {
                calls.incrementAndGet();
                return factory.get();
            }
        };
    }

    @Test
    public void testCreateIsNotCalledUntilGet() {
        AtomicInteger calls = new AtomicInteger();
        cachedSupplier(calls, () -> "value");
        assertEquals(0, calls.get());
    }

    @Test
    public void testGetReturnsCreatedValue() {
        AtomicInteger calls = new AtomicInteger();
        CachedSupplier<String> supplier = cachedSupplier(calls, () -> "value");
        assertEquals("value", supplier.get());
        assertEquals(1, calls.get());
    }

    @Test
    public void testCreateIsCalledOnlyOnce() {
        AtomicInteger calls = new AtomicInteger();
        CachedSupplier<String> supplier = cachedSupplier(calls, () -> "value");
        supplier.get();
        supplier.get();
        supplier.get();
        assertEquals(1, calls.get());
    }

    @Test
    public void testSameInstanceIsReturnedOnEveryCall() {
        AtomicInteger calls = new AtomicInteger();
        CachedSupplier<Object> supplier = cachedSupplier(calls, Object::new);
        Object first = supplier.get();
        assertSame(first, supplier.get());
        assertSame(first, supplier.get());
    }

    @Test
    public void testNullResultIsNotCached() {
        AtomicInteger calls = new AtomicInteger();
        CachedSupplier<String> supplier = cachedSupplier(calls, () -> null);
        assertNull(supplier.get());
        assertNull(supplier.get());
        assertEquals(2, calls.get());
    }
}
