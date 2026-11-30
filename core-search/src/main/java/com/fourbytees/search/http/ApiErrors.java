package com.fourbytees.search.http;

import com.google.gson.Gson;
import io.javalin.http.Context;

import java.util.Map;

final class ApiErrors {
    static final String INTERNAL_SERVER_ERROR = "Internal server error";

    private ApiErrors() {}

    static void internalServerError(Context ctx, Gson gson) {
        ctx.status(500).contentType("application/json").result(gson.toJson(Map.of("error", INTERNAL_SERVER_ERROR)));
    }
}
