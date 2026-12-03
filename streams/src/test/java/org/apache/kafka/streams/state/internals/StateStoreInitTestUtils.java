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
package org.apache.kafka.streams.state.internals;

import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.StateStoreContext;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.spy;

/**
 * Test helper for checking the order of steps in {@link StateStore#init(StateStoreContext, StateStore)}.
 */
final class StateStoreInitTestUtils {

    private StateStoreInitTestUtils() {
    }

    /**
     * Initializes {@code store} with the given context and returns whether the store already
     * reported itself as open at the moment it called {@code register()} on the context.
     */
    static boolean isOpenWhenRegistered(final StateStore store, final StateStoreContext context) {
        final AtomicReference<Boolean> openWhenRegistered = new AtomicReference<>();
        final StateStoreContext spyContext = spy(context);
        // lenient: a store calls only one of the two register() variants
        lenient().doAnswer(invocation -> {
            openWhenRegistered.compareAndSet(null, store.isOpen());
            return invocation.callRealMethod();
        }).when(spyContext).register(any(), any());
        lenient().doAnswer(invocation -> {
            openWhenRegistered.compareAndSet(null, store.isOpen());
            return invocation.callRealMethod();
        }).when(spyContext).register(any(), any(), any());

        store.init(spyContext, store);

        assertNotNull(openWhenRegistered.get(), "store did not register itself in init()");
        return openWhenRegistered.get();
    }
}
