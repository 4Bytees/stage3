package com.fourbytees.common.spi;

import com.fourbytees.common.model.BookMetadata;

import java.util.List;
import java.util.Map;

public interface RebuildSession {
    void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception;

    void commit() throws Exception;

    void abort();
}
