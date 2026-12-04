package com.fourbytees.search.http;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.Book;
import com.fourbytees.common.model.SearchResult;
import com.fourbytees.common.spi.SearchBackend;
import com.fourbytees.search.role.SearchRole;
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
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    @Test
    void returnsSanitized503OnStorageExceptionAnd400OnNonPositiveBookId() throws Exception {
        SearchBackend storageFailing = new SearchBackend() {
            @Override public SearchResult search(String q, String a, String l, Integer y, int o, int lim) {
                throw new StorageException("sqlite-secret-file");
            }
            @Override public Optional<Book> getBookById(int bookId) { return Optional.empty(); }
            @Override public List<String> availableLanguages() { return List.of(); }
            @Override public List<Integer> availableYears() { return List.of(); }
            @Override public boolean isHealthy() { return false; }
            @Override public long servedVersion() { return 0; }
        };
        Javalin app = startApp(storageFailing);
        try {
            HttpResponse<String> searchResp = search(app.port());
            assertEquals(503, searchResp.statusCode());
            assertTrue(searchResp.body().contains("Service Unavailable"));
            assertFalse(searchResp.body().contains("sqlite-secret-file"));

            HttpResponse<String> zeroId = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app.port() + "/books/0")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(400, zeroId.statusCode());

            HttpResponse<String> negId = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app.port() + "/books/-7")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertEquals(400, negId.statusCode());
        } finally {
            app.stop();
        }
    }

    @Test
    void searchRoleSyncLoopSleepsBetweenFailuresWithoutSpinning() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        SearchRole role = new SearchRole(() -> {
            calls.incrementAndGet();
            throw new StorageException("transient coordination loss");
        }, 120L);
        role.start();
        try {
            Thread.sleep(320L);
        } finally {
            role.stop();
        }
        int observed = calls.get();
        assertTrue(observed >= 1 && observed <= 5,
                "Expected throttled retries (~2-3 calls in 320ms), got spin count: " + observed);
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
        return Javalin.create(cfg -> cfg.showJavalinBanner = false)
                .get("/search", handlers::search)
                .get("/books/{id}", handlers::bookById)
                .start(port);
    }

    private static HttpResponse<String> search(int port) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/search?q=term"))
                .GET().build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    }
}
