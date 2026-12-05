package com.fourbytees.index.hazelcast;

import com.fourbytees.common.coord.hz.HazelcastCoordination;
import com.fourbytees.common.spi.BackendContext;
import com.fourbytees.common.spi.IndexBackend;
import com.fourbytees.common.spi.IndexBackendFactory;
import com.fourbytees.common.spi.IndexWriter;
import com.fourbytees.common.spi.SearchBackend;
import com.hazelcast.core.HazelcastInstance;

import java.util.Objects;
import java.util.Optional;

/**
 * {@link IndexBackendFactory} for Design B ({@code INDEX_BACKEND=hazelcast}).
 *
 * <p>Reuses the worker's embedded {@link HazelcastInstance} from {@link BackendContext#clusterHandle()}
 * without creating a second cluster or client connection.</p>
 */
public class HazelcastIndexBackendFactory implements IndexBackendFactory {
    public static final String NAME = "hazelcast";

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public IndexBackend create(BackendContext context) {
        return create(context, HazelcastIndexConfig.fromEnv());
    }

    public IndexBackend create(BackendContext context, HazelcastIndexConfig config) {
        Objects.requireNonNull(context, "BackendContext must not be null");
        Objects.requireNonNull(config, "HazelcastIndexConfig must not be null");

        HazelcastInstance hazelcast = resolveHazelcast(context);
        String nodeId = (context.nodeId() != null && !context.nodeId().isBlank())
                ? context.nodeId()
                : hazelcast.getName();

        HazelcastIndexStore store = new HazelcastIndexStore(hazelcast, config);
        HazelcastIndexDiagnostics diagnostics = new HazelcastIndexDiagnostics(
                nodeId, hazelcast, context.coordination(), store, config);
        HazelcastIndexWriter writer = new HazelcastIndexWriter(nodeId, store, diagnostics);
        HazelcastSearchBackend reader = new HazelcastSearchBackend(hazelcast, context.coordination(), store, diagnostics);

        return new IndexBackend() {
            @Override
            public String name() {
                return NAME;
            }

            @Override
            public IndexWriter writer() {
                return writer;
            }

            @Override
            public SearchBackend reader() {
                return reader;
            }

            @Override
            public Optional<Object> extension(Class<?> type) {
                if (type == null) {
                    return Optional.empty();
                }
                if (type.isInstance(diagnostics)) {
                    return Optional.of(diagnostics);
                }
                if (type.isInstance(store)) {
                    return Optional.of(store);
                }
                if (type.isInstance(writer)) {
                    return Optional.of(writer);
                }
                if (type.isInstance(reader)) {
                    return Optional.of(reader);
                }
                return Optional.empty();
            }

            @Override
            public void close() {
                reader.close();
                writer.close();
                diagnostics.close();
            }
        };
    }

    private static HazelcastInstance resolveHazelcast(BackendContext context) {
        if (context.clusterHandle() instanceof HazelcastInstance hz) {
            return hz;
        }
        if (context.coordination() instanceof HazelcastCoordination hc) {
            return hc.hazelcast();
        }
        throw new IllegalArgumentException(
                "INDEX_BACKEND=hazelcast requires an embedded HazelcastInstance in BackendContext.clusterHandle()");
    }
}
