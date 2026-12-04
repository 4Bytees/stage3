package com.fourbytees.search.http;

import com.fourbytees.common.http.ApiErrors;
import com.fourbytees.common.model.Book;
import com.fourbytees.common.model.SearchResult;
import com.fourbytees.common.spi.SearchBackend;
import com.google.gson.Gson;
import io.javalin.http.Context;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

public class SearchHandlers {
    private static final Logger log = LoggerFactory.getLogger(SearchHandlers.class);

    public static final Set<String> SUPPORTED_LANGUAGES =
            Set.of("en", "es", "fr", "de", "it", "pt", "la", "nl", "ru", "zh", "ja", "el");

    private final Supplier<SearchBackend> backend;
    private final BooleanSupplier roleEnabled;
    private final Gson gson = new Gson();

    public SearchHandlers(Supplier<SearchBackend> backend, BooleanSupplier roleEnabled) {
        this.backend = backend;
        this.roleEnabled = roleEnabled;
    }

    private void json(Context ctx, int status, Object body) {
        ctx.status(status).contentType("application/json").result(gson.toJson(body));
    }

    private void badRequest(Context ctx, String message) {
        json(ctx, 400, ApiErrors.badRequest(message));
    }

    private boolean roleOff(Context ctx) {
        if (roleEnabled.getAsBoolean()) return false;
        json(ctx, 503, ApiErrors.serviceUnavailable("Role 'search' is not enabled on this node."));
        return true;
    }

    public void search(Context ctx) {
        if (roleOff(ctx)) return;
        String q = ctx.queryParam("q");
        if (q == null || q.trim().isEmpty()) {
            badRequest(ctx, "Parameter 'q' is mandatory.");
            return;
        }
        int offset = 0;
        int limit = 20;

        String offsetStr = ctx.queryParam("offset");
        if (offsetStr != null && !offsetStr.isBlank()) {
            try {
                offset = Integer.parseInt(offsetStr.trim());
            } catch (NumberFormatException e) {
                badRequest(ctx, "Parameter 'offset' must be a valid integer.");
                return;
            }
            if (offset < 0) {
                badRequest(ctx, "Parameter 'offset' must be greater than or equal to 0.");
                return;
            }
        }
        String limitStr = ctx.queryParam("limit");
        if (limitStr != null && !limitStr.isBlank()) {
            try {
                limit = Integer.parseInt(limitStr.trim());
            } catch (NumberFormatException e) {
                badRequest(ctx, "Parameter 'limit' must be a valid integer.");
                return;
            }
            if (limit < 1 || limit > 100) {
                badRequest(ctx, "Parameter 'limit' must be between 1 and 100.");
                return;
            }
        }
        String author = ctx.queryParam("author");
        String lang = ctx.queryParam("language");
        if (lang != null && !lang.isBlank()) {
            lang = lang.trim().toLowerCase(Locale.ROOT);
            if (!SUPPORTED_LANGUAGES.contains(lang)) {
                badRequest(ctx, "Language filter '" + lang + "' is not supported. Supported ISO codes: "
                        + SUPPORTED_LANGUAGES);
                return;
            }
        }
        Integer year = null;
        String yearStr = ctx.queryParam("year");
        if (yearStr != null && !yearStr.isBlank()) {
            try {
                year = Integer.parseInt(yearStr.trim());
            } catch (NumberFormatException e) {
                badRequest(ctx, "Parameter 'year' must be a valid 4-digit integer.");
                return;
            }
            if (year < 1000 || year > 9999) {
                badRequest(ctx, "Parameter 'year' must be a 4-digit integer (e.g. 1813).");
                return;
            }
        }

        SearchResult result;
        try {
            result = backend.get().search(q, author, lang, year, offset, limit);
        } catch (Exception e) {
            log.error("Storage or backend failure while executing /search", e);
            json(ctx, ApiErrors.statusForFailure(e), ApiErrors.bodyForFailure(e));
            return;
        }

        Map<String, String> filters = new HashMap<>();
        if (author != null && !author.isBlank()) filters.put("author", author);
        if (lang != null && !lang.isBlank()) filters.put("language", lang);
        if (year != null) filters.put("year", String.valueOf(year));

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("query", q);
        body.put("filters", filters);
        body.put("total", result.total());
        body.put("offset", offset);
        body.put("limit", limit);
        body.put("results", result.books());
        json(ctx, 200, body);
    }

    public void bookById(Context ctx) {
        if (roleOff(ctx)) return;
        int bookId;
        try {
            bookId = Integer.parseInt(ctx.pathParam("id"));
        } catch (NumberFormatException e) {
            badRequest(ctx, "Invalid book ID format.");
            return;
        }
        if (bookId <= 0) {
            badRequest(ctx, "Invalid book ID format.");
            return;
        }
        try {
            Optional<Book> book = backend.get().getBookById(bookId);
            if (book.isPresent()) {
                json(ctx, 200, book.get());
            } else {
                json(ctx, 404, ApiErrors.notFound("Book with ID " + bookId + " was not found."));
            }
        } catch (Exception e) {
            log.error("Unexpected failure while executing /books/{}", bookId, e);
            json(ctx, ApiErrors.statusForFailure(e), ApiErrors.bodyForFailure(e));
        }
    }

    public void filters(Context ctx) {
        if (roleOff(ctx)) return;
        try {
            Map<String, Object> body = new HashMap<>();
            body.put("languages", backend.get().availableLanguages());
            body.put("years", backend.get().availableYears());
            json(ctx, 200, body);
        } catch (Exception e) {
            log.error("Unexpected failure while executing /search/filters", e);
            json(ctx, ApiErrors.statusForFailure(e), ApiErrors.bodyForFailure(e));
        }
    }
}
