package com.fourbytees.index.sqlite;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Directory of published, immutable index snapshots: {@code metadata_vN.db} plus {@code metadata_vN.db.sha256}.
 * A snapshot is built with {@code VACUUM INTO} (a consistent single file, no WAL sidecars) into a temporary
 * name and then renamed atomically, so a half-written file is never visible under its final name.
 */
public final class SnapshotStore {
    private static final Logger log = LoggerFactory.getLogger(SnapshotStore.class);
    private static final Pattern NAME = Pattern.compile("metadata_v(\\d+)\\.db");

    private final Path dir;

    public SnapshotStore(String directory) {
        this.dir = Path.of(directory).toAbsolutePath();
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot create snapshot dir " + dir, e);
        }
    }

    public Path dir() {
        return dir;
    }

    private Path fileFor(long version) {
        return dir.resolve("metadata_v" + version + ".db");
    }

    private Path hashFileFor(long version) {
        return dir.resolve("metadata_v" + version + ".db.sha256");
    }

    /** Builds metadata_v{version}.db from {@code sourceDbPath} and returns its final path. */
    public Path publishSnapshot(long version, String sourceDbPath) {
        Path tmp = dir.resolve("metadata_v" + version + ".db.building");
        try {
            Files.deleteIfExists(tmp);
            try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + sourceDbPath);
                 Statement st = conn.createStatement()) {
                st.execute("PRAGMA busy_timeout=30000");
                st.execute("VACUUM INTO '" + tmp.toString().replace("'", "''") + "'");
            }
            String hash = sha256(tmp);
            Path target = fileFor(version);
            Files.writeString(hashFileFor(version), hash + "\n", StandardCharsets.UTF_8);
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException atomicUnsupported) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
            log.info("Snapshot v{} published: {} ({} bytes, sha256={})", version, target, size(version), hash);
            return target;
        } catch (SQLException | IOException e) {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException ignored) {
                // best effort
            }
            throw new IllegalStateException("Could not publish snapshot v" + version + ": " + e.getMessage(), e);
        }
    }

    public Optional<Path> findSnapshot(long version) {
        Path p = fileFor(version);
        return Files.isRegularFile(p) ? Optional.of(p) : Optional.empty();
    }

    public long size(long version) {
        try {
            return Files.size(fileFor(version));
        } catch (IOException e) {
            return -1L;
        }
    }

    public Optional<String> sha256Of(long version) {
        try {
            return Optional.of(Files.readString(hashFileFor(version), StandardCharsets.UTF_8).trim());
        } catch (IOException e) {
            return Optional.empty();
        }
    }

    /** Keeps only the {@code keep} highest versions; older files are deleted. */
    public void retainLatest(int keep) {
        List<Long> versions = new ArrayList<>();
        try (Stream<Path> files = Files.list(dir)) {
            files.forEach(f -> {
                Matcher m = NAME.matcher(f.getFileName().toString());
                if (m.matches()) versions.add(Long.parseLong(m.group(1)));
            });
        } catch (IOException e) {
            log.warn("Could not list snapshots: {}", e.toString());
            return;
        }
        versions.sort(Long::compare);
        for (int i = 0; i < versions.size() - Math.max(1, keep); i++) {
            long v = versions.get(i);
            try {
                Files.deleteIfExists(fileFor(v));
                Files.deleteIfExists(hashFileFor(v));
            } catch (IOException e) {
                log.warn("Could not delete old snapshot v{}: {}", v, e.toString());
            }
        }
    }

    public static String sha256(Path file) throws IOException {
        try (InputStream in = Files.newInputStream(file)) {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] buf = new byte[1 << 16];
            int n;
            while ((n = in.read(buf)) > 0) md.update(buf, 0, n);
            return HexFormat.of().formatHex(md.digest());
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
