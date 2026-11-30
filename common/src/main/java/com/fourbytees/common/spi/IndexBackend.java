package com.fourbytees.common.spi;

public interface IndexBackend {
    String name();

    IndexWriter writer();

    SearchBackend reader();

    void close();
}
