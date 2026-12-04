package com.fourbytees.common.http;

import com.fourbytees.common.error.StorageException;
import com.google.gson.Gson;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Centralized, sanitized HTTP JSON error payload builders shared across all worker endpoints.
 * Never exposes internal exception messages or stack traces to callers.
 */
public final class ApiErrors {
    public static final String INTERNAL_SERVER_ERROR = "Internal server error";
    public static final String STORAGE_UNAVAILABLE_MESSAGE = "Storage backend is temporarily unavailable.";

    private ApiErrors() {}

    public static Map<String, Object> badRequest(String message) {
        return withMessage("Bad Request", message);
    }

    public static Map<String, Object> notFound(String message) {
        return withMessage("Not Found", message);
    }

    public static Map<String, Object> conflict(String message) {
        return withMessage("Conflict", message);
    }

    public static Map<String, Object> serviceUnavailable(String message) {
        return withMessage("Service Unavailable", message);
    }

    public static Map<String, Object> storageUnavailable() {
        return serviceUnavailable(STORAGE_UNAVAILABLE_MESSAGE);
    }

    public static Map<String, Object> internalServerError() {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", INTERNAL_SERVER_ERROR);
        return body;
    }

    public static int statusForFailure(Throwable failure) {
        return isStorageFailure(failure) ? 503 : 500;
    }

    public static Map<String, Object> bodyForFailure(Throwable failure) {
        return isStorageFailure(failure) ? storageUnavailable() : internalServerError();
    }

    public static boolean isStorageFailure(Throwable failure) {
        Throwable cursor = failure;
        while (cursor != null) {
            if (cursor instanceof StorageException) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    public static String toJson(Gson gson, Map<String, Object> body) {
        return gson.toJson(body);
    }

    private static Map<String, Object> withMessage(String error, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", error);
        if (message != null && !message.isBlank()) {
            body.put("message", message);
        }
        return body;
    }
}
