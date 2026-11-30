package com.fourbytees.common.spi;

public interface KeyedLock {
    void lock(Object key);

    boolean tryLock(Object key);

    void unlock(Object key);
}
