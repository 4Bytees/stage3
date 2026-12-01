package com.fourbytees.common.spi;

import com.fourbytees.common.model.Book;
import com.fourbytees.common.model.SearchResult;

import java.util.List;
import java.util.Optional;

public interface SearchBackend {

    SearchResult search(String rawQuery, String authorFilter, String languageFilter,
                        Integer yearFilter, int offset, int limit) throws Exception;

    Optional<Book> getBookById(int bookId) throws Exception;

    List<String> availableLanguages() throws Exception;

    List<Integer> availableYears() throws Exception;

    boolean isHealthy();

    long servedVersion();

    default void close() {
    }
}
