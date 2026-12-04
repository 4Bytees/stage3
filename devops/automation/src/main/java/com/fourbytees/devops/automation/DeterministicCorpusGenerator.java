package com.fourbytees.devops.automation;

import com.fourbytees.common.parser.BodyTokenizer;
import com.fourbytees.devops.monitor.RunArtifacts;

import java.util.Random;

/**
 * Generates deterministic, realistic Gutenberg-compatible plain-text documents with configurable
 * length ({@code wordsPerBook}), vocabulary size ({@code vocabSize}), and seed.
 *
 * <p>Each generated book includes:</p>
 * <ul>
 *   <li>Standard Gutenberg header fields ({@code Title}, {@code Author}, {@code Language}, {@code Release Date})</li>
 *   <li>{@code *** START OF THE PROJECT GUTENBERG EBOOK ***} delimiter matching {@code GutenbergDownloader.split}</li>
 *   <li>Shared benchmark term {@code commonterm} and ground-truth ID term {@code idtermx<base26>}</li>
 *   <li>Zipf-skewed deterministic vocabulary tokens producing realistic inverted-index postings growth</li>
 * </ul>
 */
public final class DeterministicCorpusGenerator {
    public static final int DEFAULT_WORDS_PER_BOOK = 400;
    public static final int DEFAULT_VOCAB_SIZE = 2_000;
    public static final long DEFAULT_SEED = 42L;

    private static final String[] AUTHORS = {
            "Jane Austen", "Herman Melville", "Mary Shelley", "Charles Dickens",
            "Jules Verne", "Miguel de Cervantes", "Victor Hugo", "Fyodor Dostoevsky"
    };
    private static final String[] LANGUAGES = {"English", "Spanish", "French", "German"};

    private final int wordsPerBook;
    private final int vocabSize;
    private final long seed;
    private final String[] vocabulary;

    public DeterministicCorpusGenerator() {
        this(DEFAULT_WORDS_PER_BOOK, DEFAULT_VOCAB_SIZE, DEFAULT_SEED);
    }

    public DeterministicCorpusGenerator(int wordsPerBook, int vocabSize, long seed) {
        if (wordsPerBook < 10) {
            throw new IllegalArgumentException("wordsPerBook must be >= 10");
        }
        if (vocabSize < 20) {
            throw new IllegalArgumentException("vocabSize must be >= 20");
        }
        this.wordsPerBook = wordsPerBook;
        this.vocabSize = vocabSize;
        this.seed = seed;
        this.vocabulary = buildVocabulary(vocabSize);
    }

    public int wordsPerBook() { return wordsPerBook; }
    public int vocabSize() { return vocabSize; }
    public long seed() { return seed; }

    public static String uniqueTermFor(int bookId) {
        return "idtermx" + RunArtifacts.base26Slug(bookId);
    }

    public String generateBook(int bookId) {
        if (bookId <= 0) {
            throw new IllegalArgumentException("bookId must be positive");
        }
        String slug = RunArtifacts.base26Slug(bookId);
        String author = AUTHORS[bookId % AUTHORS.length];
        String language = LANGUAGES[bookId % LANGUAGES.length];
        int year = 1800 + (bookId % 225);

        StringBuilder sb = new StringBuilder(wordsPerBook * 10 + 256);
        sb.append("Title: Deterministic Corpus Volume ").append(slug).append('\n');
        sb.append("Author: ").append(author).append('\n');
        sb.append("Language: ").append(language).append('\n');
        sb.append("Release Date: ").append(year).append('\n');
        sb.append("*** START OF THE PROJECT GUTENBERG EBOOK ***\n");
        sb.append(generateBody(bookId));
        return sb.toString();
    }

    public String generateBody(int bookId) {
        Random rng = new Random(seed ^ (bookId * 0x9E3779B97F4A7C15L));
        StringBuilder body = new StringBuilder(wordsPerBook * 10);
        // Always include commonterm (weighted by bookId % 5 + 1 for deterministic ranking variety) and unique idterm
        int commonRepeats = (bookId % 5) + 1;
        for (int i = 0; i < commonRepeats; i++) {
            body.append("commonterm ");
        }
        body.append(uniqueTermFor(bookId)).append(' ');

        int remaining = Math.max(0, wordsPerBook - commonRepeats - 1);
        for (int i = 0; i < remaining; i++) {
            // Skewed Zipf-like draw: squared uniform favors frequent core terms while exercising long tail
            double u = rng.nextDouble();
            int idx = (int) Math.floor(u * u * vocabSize);
            if (idx >= vocabSize) idx = vocabSize - 1;
            body.append(vocabulary[idx]);
            body.append((i + 1) % 14 == 0 ? ".\n" : ' ');
        }
        body.append('\n');
        return body.toString();
    }

    /**
     * Computes the exact real unique postings count produced by {@link BodyTokenizer} for {@code bookId}.
     */
    public int realPostingsCount(int bookId) {
        return BodyTokenizer.tokenize(generateBody(bookId)).postings().size();
    }

    private static String[] buildVocabulary(int size) {
        String[] vocab = new String[size];
        for (int i = 0; i < size; i++) {
            vocab[i] = "lex" + RunArtifacts.base26Slug(i + 1) + "term";
        }
        return vocab;
    }
}
