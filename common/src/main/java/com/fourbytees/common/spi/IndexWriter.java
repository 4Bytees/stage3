package com.fourbytees.common.spi;

import com.fourbytees.common.model.BookMetadata;

import java.util.List;
import java.util.Map;

public interface IndexWriter {

    void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws Exception;

    RebuildSession beginRebuild() throws Exception;

    int indexedBooksCount();

    double sizeMb();
}
