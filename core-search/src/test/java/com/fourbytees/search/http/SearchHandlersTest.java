package com.fourbytees.search.http;

import com.fourbytees.common.model.Book;
import com.fourbytees.common.model.SearchResult;
import com.fourbytees.common.spi.SearchBackend;
import io.javalin.Javalin;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SearchHandlersTest {
    @Test
    void returnsInternalServerErrorWhenSearchStorageFails() throws Exception {
        Javalin app = startApp(backend(true));
        try {
            HttpResponse<String> response = search(app.port());
            assertEquals(500, response.statusCode());
            assertTrue(response.body().contains("Internal server error"));
        } finally {
            app.stop();
        }
    }

    @Test
    void returnsSuccessfulEmptyResultWhenSearchHasNoMatches() throws Exception {
        Javalin app = startApp(backend(false));
        try {
            HttpResponse<String> response = search(app.port());
            assertEquals(200, response.statusCode());
            assertTrue(response.body().contains("\"total\":0"));
        } finally {
            app.stop();
        }
    }

    private static SearchBackend backend(boolean failSearch) {
        return new SearchBackend() {
            @Override
            public SearchResult search(String rawQuery, String authorFilter, String languageFilter,
                                       Integer yearFilter, int offset, int limit) throws Exception {
                if (failSearch) {
                    throw new SQLException("database unavailable");
                }
                return new SearchResult(List.of(), 0);
            }

            @Override
            public Optional<Book> getBookById(int bookId) {
                return Optional.empty();
            }

            @Override
            public List<String> availableLanguages() {
                return List.of();
            }

            @Override
            public List<Integer> availableYears() {
                return List.of();
            }

            @Override
            public boolean isHealthy() {
                return true;
            }

            @Override
            public long servedVersion() {
                return 0;
            }
        };
    }

    private static Javalin startApp(SearchBackend backend) throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        SearchHandlers handlers = new SearchHandlers(() -> backend, () -> true);
        return Javalin.create().get("/search", handlers::search).start(port);
    }

    private static HttpResponse<String> search(int port) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/search?q=term"))
                .GET().build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    }
}
