package com.fourbytees.indexing.service;

import com.fourbytees.common.model.BookMetadata;

import java.util.List;
import java.util.Map;

public record ParsedBook(BookMetadata metadata, Map<String, List<Integer>> postings) {
}
