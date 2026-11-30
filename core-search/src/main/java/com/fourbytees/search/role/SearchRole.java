package com.fourbytees.search.role;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.role.Role;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class SearchRole implements Role {
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong served = new AtomicLong();

    @Override public String name() { return SystemConstants.ROLE_SEARCH; }

    @Override public void start() { running.set(true); }

    @Override public void stop() { running.set(false); }

    @Override public boolean isRunning() { return running.get(); }

    public void countRequest() { served.incrementAndGet(); }

    @Override
    public java.util.Map<String, Object> status() {
        return java.util.Map.of("running", isRunning(), "requestsServed", served.get());
    }
}
