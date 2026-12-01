package com.transferpilot.jobs;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;

/** Optional versioned settings, serialized on the existing repository monitor. */
final class ExecutionSettings {
    static final int MAX_CONCURRENCY = 4;
    record Snapshot(int schemaVersion, int concurrency) { }
    private final JobStore repository;
    private final FailureInjector faults;
    private final Path path, marker;
    private final ObjectMapper json = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES).disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT).build();
    private int concurrency;
    ExecutionSettings(JobStore repository, FailureInjector faults, int initial) throws IOException {
        validate(initial); this.repository = repository; this.faults = faults;
        path = repository.directory().resolve("execution-settings.json"); marker = path.resolveSibling("execution-settings-v1");
        if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
            try (var remnants = Files.newDirectoryStream(repository.directory(), "execution-settings-*.tmp")) {
                if (Files.exists(marker, LinkOption.NOFOLLOW_LINKS) || remnants.iterator().hasNext()) throw new IOException("Used execution settings missing; inspection required.");
            }
            save(initial); return;
        }
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) > 4096) throw new IOException("Invalid execution settings file.");
        try {
            var tree = json.readTree(Files.readAllBytes(path));
            if (tree == null || !tree.path("schemaVersion").isIntegralNumber() || !tree.path("schemaVersion").canConvertToInt()
                    || !tree.path("concurrency").isIntegralNumber() || !tree.path("concurrency").canConvertToInt())
                throw new IOException("Execution settings require integer schema/concurrency values.");
            Snapshot snapshot = json.treeToValue(tree, Snapshot.class);
            if (snapshot.schemaVersion() != 1) throw new IOException("Unsupported execution settings schema.");
            validate(snapshot.concurrency()); concurrency = snapshot.concurrency();
        } catch (RuntimeException error) { throw new IOException("Invalid execution settings; original preserved.", error); }
    }
    static void validate(int limit) {
        if (limit < 1 || limit > MAX_CONCURRENCY) throw new IllegalArgumentException("Concurrency must be between 1 and " + MAX_CONCURRENCY + ".");
    }
    int concurrency() { synchronized (repository) { return concurrency; } }
    void save(int limit) throws IOException {
        validate(limit);
        synchronized (repository) {
            try {
                byte[] bytes = json.writeValueAsBytes(new Snapshot(1, limit));
                if (!Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
                    try (var file = FileChannel.open(marker, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                        ByteBuffer buffer = ByteBuffer.wrap("TransferPilot execution settings v1\n".getBytes(java.nio.charset.StandardCharsets.UTF_8));
                        while (buffer.hasRemaining()) file.write(buffer); file.force(true);
                    }
                }
                Path temporary = Files.createTempFile(repository.directory(), "execution-settings-", ".tmp");
                try {
                    try (var file = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                        ByteBuffer buffer = ByteBuffer.wrap(bytes); while (buffer.hasRemaining()) file.write(buffer); file.force(true);
                    }
                    faults.check(FailureInjector.Point.BEFORE_SETTINGS_REPLACE);
                    Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                    concurrency = limit;
                } finally { Files.deleteIfExists(temporary); }
            } catch (IOException error) { repository.recordMetadataFailure(error); throw error; }
        }
    }
}
