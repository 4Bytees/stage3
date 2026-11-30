package com.fourbytees.common.spi;

public interface IndexVersion {
    long current();

    long increment();
}
