Design B backend (index distributed in Hazelcast). Owned by another block: implement
`com.fourbytees.common.spi.IndexBackendFactory` (name "hazelcast") and list it in
META-INF/services. `BackendContext.clusterHandle()` is the embedded `HazelcastInstance`.
