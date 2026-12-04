package com.fourbytees.common.role;

public interface Role {
    String name();

    void start();
    void stop();

    boolean isRunning();

    default java.util.Map<String, Object> status() {
        return java.util.Map.of("running", isRunning());
    }
}
