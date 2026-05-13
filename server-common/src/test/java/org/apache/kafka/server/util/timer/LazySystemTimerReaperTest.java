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
package org.apache.kafka.server.util.timer;

import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class LazySystemTimerReaperTest {
    private static class FutureTimerTask<T> extends TimerTask {
        CompletableFuture<T> future = new CompletableFuture<>();

        FutureTimerTask(long delayMs) {
            super(delayMs);
        }

        @Override
        public void run() {
            future.completeExceptionally(new TimeoutException(
                String.format("Future failed to be completed before timeout of %sMs ms was reached", delayMs)));
        }
    }

    private <T> CompletableFuture<T> add(Timer timer, long delayMs) {
        FutureTimerTask<T> task = new FutureTimerTask<>(delayMs);
        timer.add(task);
        return task.future;
    }

    @Test
    public void testDoesNotStartReaperThreadUntilTaskAdded() throws Exception {
        String reaperName = "lazy-reaper-start";
        try (LazySystemTimerReaper timer = new LazySystemTimerReaper(reaperName, new SystemTimer("lazy-timer-start"))) {
            assertFalse(timer.isStarted());
            assertFalse(threadExists(reaperName));

            CompletableFuture<Void> task = add(timer, 100L);

            TestUtils.waitForCondition(timer::isStarted, "lazy reaper did not start");
            TestUtils.waitForCondition(() -> threadExists(reaperName), "lazy reaper thread did not appear");
            TestUtils.assertFutureThrows(TimeoutException.class, task);
        }
    }

    @Test
    public void testCloseWithoutStartingReaperClosesUnderlyingTimer() throws Exception {
        Timer timer = Mockito.mock(Timer.class);
        LazySystemTimerReaper lazyReaper = new LazySystemTimerReaper("lazy-reaper-close", timer);
        lazyReaper.close();
        Mockito.verify(timer, Mockito.times(1)).close();
    }

    @Test
    public void testRejectsNullName() {
        assertThrows(NullPointerException.class, () ->
            new LazySystemTimerReaper(null, Mockito.mock(Timer.class)));
    }

    @Test
    public void testRejectsNullTimer() {
        assertThrows(NullPointerException.class, () ->
            new LazySystemTimerReaper("lazy-reaper", null));
    }

    private boolean threadExists(String name) {
        return Thread.getAllStackTraces().keySet().stream().anyMatch(thread -> thread.getName().equals(name));
    }
}
