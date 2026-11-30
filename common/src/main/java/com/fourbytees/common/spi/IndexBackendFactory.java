package com.fourbytees.common.spi;

public interface IndexBackendFactory {

    String name();

    IndexBackend create(BackendContext context) throws Exception;
}
