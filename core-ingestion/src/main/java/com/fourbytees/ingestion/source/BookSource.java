package com.fourbytees.ingestion.source;

import java.io.IOException;

public interface BookSource {

    record Fetched(String header, String body) {}

    Fetched fetch(int bookId) throws IOException, InterruptedException;
}
