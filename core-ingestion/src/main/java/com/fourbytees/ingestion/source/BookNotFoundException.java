package com.fourbytees.ingestion.source;

public class BookNotFoundException extends RuntimeException {
    private final int bookId;

    public BookNotFoundException(int bookId) {
        super("Book " + bookId + " does not exist (HTTP 404)");
        this.bookId = bookId;
    }

    public int bookId() {
        return bookId;
    }
}
