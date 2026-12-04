package com.fourbytees.common.spi;

public interface DistributedLock {
    void lock();

    boolean tryLock();
    boolean tryLock(long waitMs) throws InterruptedException;

    void unlock();
}
