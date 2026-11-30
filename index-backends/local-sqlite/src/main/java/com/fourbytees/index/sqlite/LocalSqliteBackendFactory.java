package com.fourbytees.index.sqlite;

import com.fourbytees.common.config.Env;
import com.fourbytees.common.spi.BackendContext;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.common.spi.IndexBackendFactory;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.SearchBackend;

/** {@code INDEX_BACKEND=local-sqlite}: one SQLite file per node ({@code SQLITE_DB_PATH}). */
public class LocalSqliteBackendFactory implements IndexBackendFactory {
    public static final String NAME = "local-sqlite";

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public IndexBackend create(BackendContext context) {
        String path = Env.get("SQLITE_DB_PATH", "./data/index.db");
        int pool = Env.getInt("SQLITE_READ_POOL", 4);
        SqliteStore store = new SqliteStore(path);       // creates the schema; readers need the file to exist
        SqliteIndexWriter writer = new SqliteIndexWriter(store);
        SqliteSearchBackend reader = new SqliteSearchBackend(path, pool);
        return new IndexBackend() {
            @Override public String name() { return NAME; }
            @Override public IndexWriter writer() { return writer; }
            @Override public SearchBackend reader() { return reader; }
            @Override public void close() { reader.close(); }
        };
    }
}
