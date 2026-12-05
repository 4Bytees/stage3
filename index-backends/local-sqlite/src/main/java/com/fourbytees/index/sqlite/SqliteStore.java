package com.fourbytees.index.sqlite;

import com.fourbytees.common.error.StorageException;
import com.fourbytees.common.model.BookMetadata;
import com.google.gson.Gson;
import org.sqlite.SQLiteConfig;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** Schema and write operations of one SQLite index file (Stage 2 SqliteRepository, without Hazelcast). */
public class SqliteStore {
    static final int BUSY_TIMEOUT_MS = 30_000;

    private final String dbFilePath;
    private final String jdbcUrl;
    private final Properties connectionProps;
    private final Gson gson = new Gson();

    public SqliteStore(String dbFilePath) {
        this.dbFilePath = dbFilePath;
        this.jdbcUrl = "jdbc:sqlite:" + dbFilePath;
        SQLiteConfig cfg = new SQLiteConfig();
        cfg.setBusyTimeout(BUSY_TIMEOUT_MS);
        cfg.setTransactionMode(SQLiteConfig.TransactionMode.IMMEDIATE);
        this.connectionProps = cfg.toProperties();
        init();
    }

    Connection openConnection() throws SQLException {
        return DriverManager.getConnection(jdbcUrl, connectionProps);
    }

    public String path() {
        return dbFilePath;
    }

    private void init() {
        File file = new File(dbFilePath);
        if (file.getParentFile() != null) {
            file.getParentFile().mkdirs();
        }
        try (Connection conn = openConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("PRAGMA busy_timeout=" + BUSY_TIMEOUT_MS + ";");
            stmt.execute("PRAGMA journal_mode=WAL;");
            stmt.execute("PRAGMA synchronous=NORMAL;");
            stmt.execute("CREATE TABLE IF NOT EXISTS books ("
                    + "book_id INTEGER PRIMARY KEY, title TEXT, author TEXT, language TEXT, year INTEGER);");
            stmt.execute("CREATE TABLE IF NOT EXISTS postings ("
                    + "term TEXT, book_id INTEGER, freq INTEGER, positions TEXT, PRIMARY KEY (term, book_id));");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_postings_term ON postings(term);");
            stmt.execute("CREATE INDEX IF NOT EXISTS idx_postings_book_id ON postings(book_id);");
        } catch (SQLException e) {
            throw new IllegalStateException("Failed to initialize SQLite schema at " + dbFilePath, e);
        }
    }

    /** Idempotent: previous rows of the book are replaced in a single transaction. */
    public void saveBookIndex(BookMetadata meta, Map<String, List<Integer>> postings) throws SQLException {
        try (Connection conn = openConnection()) {
            conn.setAutoCommit(false);
            try {
                try (PreparedStatement delPost = conn.prepareStatement("DELETE FROM postings WHERE book_id = ?");
                     PreparedStatement delBook = conn.prepareStatement("DELETE FROM books WHERE book_id = ?")) {
                    delPost.setInt(1, meta.bookId());
                    delPost.executeUpdate();
                    delBook.setInt(1, meta.bookId());
                    delBook.executeUpdate();
                }
                try (PreparedStatement insBook = conn.prepareStatement(
                        "INSERT INTO books (book_id, title, author, language, year) VALUES (?, ?, ?, ?, ?)")) {
                    insBook.setInt(1, meta.bookId());
                    insBook.setString(2, meta.title());
                    insBook.setString(3, meta.author());
                    insBook.setString(4, meta.language());
                    if (meta.year() != null) {
                        insBook.setInt(5, meta.year());
                    } else {
                        insBook.setNull(5, Types.INTEGER);
                    }
                    insBook.executeUpdate();
                }
                try (PreparedStatement insPost = conn.prepareStatement(
                        "INSERT INTO postings (term, book_id, freq, positions) VALUES (?, ?, ?, ?)")) {
                    for (Map.Entry<String, List<Integer>> entry : postings.entrySet()) {
                        insPost.setString(1, entry.getKey());
                        insPost.setInt(2, meta.bookId());
                        insPost.setInt(3, entry.getValue().size());
                        insPost.setString(4, gson.toJson(entry.getValue()));
                        insPost.addBatch();
                    }
                    insPost.executeBatch();
                }
                conn.commit();
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            }
        }
    }

    /**
     * Swaps the whole content of this database with another complete database inside one write
     * transaction. The file is never replaced, so readers' connections stay valid and see either the
     * old or the new content, never a partial index.
     */
    public void replaceContentsFrom(String sourceDbFilePath) throws SQLException {
        try (Connection conn = openConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("PRAGMA busy_timeout=" + BUSY_TIMEOUT_MS + ";");
            try (PreparedStatement attach = conn.prepareStatement("ATTACH DATABASE ? AS replacement")) {
                attach.setString(1, sourceDbFilePath);
                attach.execute();
            }
            try {
                stmt.execute("BEGIN IMMEDIATE");
                try {
                    stmt.execute("DELETE FROM main.postings");
                    stmt.execute("DELETE FROM main.books");
                    stmt.execute("INSERT INTO main.books (book_id, title, author, language, year) "
                            + "SELECT book_id, title, author, language, year FROM replacement.books");
                    stmt.execute("INSERT INTO main.postings (term, book_id, freq, positions) "
                            + "SELECT term, book_id, freq, positions FROM replacement.postings");
                    stmt.execute("COMMIT");
                } catch (SQLException e) {
                    try {
                        stmt.execute("ROLLBACK");
                    } catch (SQLException rollbackFailure) {
                        e.addSuppressed(rollbackFailure);
                    }
                    throw e;
                }
            } finally {
                try {
                    stmt.execute("DETACH DATABASE replacement");
                } catch (SQLException ignored) {
                    // closing the connection detaches anyway
                }
            }
            stmt.execute("PRAGMA wal_checkpoint(PASSIVE);");
        }
    }

    public int booksCount() {
        try (Connection conn = openConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM books")) {
            return rs.next() ? rs.getInt(1) : 0;
        } catch (SQLException e) {
            throw new StorageException("Failed to count indexed books in SQLite at " + dbFilePath, e);
        }
    }

    public double sizeMb() {
        File file = new File(dbFilePath);
        return file.exists() ? (double) file.length() / (1024 * 1024) : 0.0;
    }

    /** Deletes a database with its WAL, SHM and journal files. All connections must be closed. */
    public static void deleteDatabaseFiles(String dbFilePath) {
        for (String suffix : new String[] {"", "-wal", "-shm", "-journal"}) {
            try {
                Files.deleteIfExists(Path.of(dbFilePath + suffix));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
