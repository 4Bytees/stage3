package com.fourbytees.common.model;

import java.util.List;

public record SearchResult(List<Book> books, int total) {}
