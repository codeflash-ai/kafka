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

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A {@link Timer} wrapper that defers starting the reaper thread until the first task is added.
 *
 * <p>This keeps startup thread count flat for components that construct timers eagerly but do not
 * schedule any work until the subsystem receives traffic.</p>
 */
public class LazySystemTimerReaper implements Timer {
    private final Timer timer;
    private final String reaperThreadName;
    private final AtomicReference<SystemTimerReaper> reaper = new AtomicReference<>();

    public LazySystemTimerReaper(String reaperThreadName, Timer timer) {
        this.timer = Objects.requireNonNull(timer, "timer must not be null");
        this.reaperThreadName = Objects.requireNonNull(reaperThreadName, "reaperThreadName must not be null");
    }

    @Override
    public void add(TimerTask timerTask) {
        maybeStartReaper();
        timer.add(timerTask);
    }

    @Override
    public boolean advanceClock(long timeoutMs) throws InterruptedException {
        return timer.advanceClock(timeoutMs);
    }

    @Override
    public int size() {
        return timer.size();
    }

    @Override
    public void close() throws Exception {
        SystemTimerReaper currentReaper = reaper.get();
        if (currentReaper != null) {
            currentReaper.close();
        } else {
            timer.close();
        }
    }

    private void maybeStartReaper() {
        if (reaper.get() == null) {
            synchronized (this) {
                if (reaper.get() == null) {
                    reaper.set(new SystemTimerReaper(reaperThreadName, timer));
                }
            }
        }
    }

    // visible for testing
    boolean isStarted() {
        return reaper.get() != null;
    }
}
