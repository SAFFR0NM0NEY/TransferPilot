package com.transferpilot.jobs;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;

/** Serialized with the existing journals on the JobStore metadata monitor. */
final class QueueJournal {
    record Snapshot(int schemaVersion, long nextSequence, List<QueueEntry> entries) { }
    private final JobStore repository;
    private final FailureInjector faults;
    private final Path path, marker;
    private final ObjectMapper json = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES).enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT).build();
    private Map<String, QueueEntry> entries = Map.of();
    private long nextSequence = 1;
    QueueJournal(JobStore repository, FailureInjector faults) throws IOException {
        this.repository = repository; this.faults = faults;
        path = repository.directory().resolve("queue.json"); marker = path.resolveSibling("queue-contract-v1");
        if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
            try (var files = Files.newDirectoryStream(repository.directory(), "queue-*.tmp")) {
                if (Files.exists(marker, LinkOption.NOFOLLOW_LINKS) || files.iterator().hasNext()) throw new IOException("Used queue journal missing; inspection required.");
            }
            return;
        }
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) > 16 * 1024 * 1024) throw new IOException("Invalid queue journal file.");
        try {
            var tree = json.readTree(Files.readAllBytes(path));
            if (tree == null || !tree.path("schemaVersion").isIntegralNumber() || tree.path("schemaVersion").intValue() != 1) throw new IOException("Unsupported queue schema.");
            Snapshot snapshot = json.treeToValue(tree, Snapshot.class);
            Map<String, QueueEntry> loaded = new LinkedHashMap<>();
            if (snapshot.entries() == null) throw new IOException("Queue entries missing.");
            for (var entry : snapshot.entries()) if (entry == null || loaded.putIfAbsent(entry.id(), entry) != null) throw new IOException("Duplicate/null queue entry.");
            validate(loaded, snapshot.nextSequence()); entries = Map.copyOf(loaded); nextSequence = snapshot.nextSequence();
        } catch (RuntimeException error) { throw new IOException("Invalid queue journal; original preserved.", error); }
    }
    List<QueueEntry> list() { synchronized (repository) { return entries.values().stream().sorted(Comparator.comparingLong(QueueEntry::sequence)).toList(); } }
    QueueEntry get(String id) { synchronized (repository) { var entry = entries.get(id); if (entry == null) throw new IllegalArgumentException("Unknown queue job."); return entry; } }
    long nextSequence() { synchronized (repository) { return nextSequence; } }
    void save(QueueEntry expected, QueueEntry entry) throws IOException {
        synchronized (repository) {
            if (!Objects.equals(entries.get(entry.id()), expected)) throw new IOException("Stale queue update rejected.");
            if (expected != null && (!expected.source().equals(entry.source()) || !expected.destination().equals(entry.destination())
                    || !Objects.equals(expected.expectedSha256(), entry.expectedSha256()) || expected.timeoutNanos() != entry.timeoutNanos()
                    || expected.maxRedirects() != entry.maxRedirects() || expected.handoff() != entry.handoff()
                    || expected.submissionSequence() != entry.submissionSequence())) throw new IOException("Stable queue identity changed.");
            var next = new LinkedHashMap<>(entries); next.put(entry.id(), entry);
            long sequence = Math.max(nextSequence, Math.incrementExact(entry.sequence())); validate(next, sequence);
            byte[] bytes = json.writerWithDefaultPrettyPrinter().writeValueAsBytes(new Snapshot(1, sequence, List.copyOf(next.values())));
            if (bytes.length > 16 * 1024 * 1024) throw new IOException("Queue journal size limit reached.");
            if (!Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
                try (var file = FileChannel.open(marker, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                    ByteBuffer buffer = ByteBuffer.wrap("TransferPilot queue version 1\n".getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    while (buffer.hasRemaining()) file.write(buffer); file.force(true);
                }
            }
            Path temporary = Files.createTempFile(repository.directory(), "queue-", ".tmp");
            try {
                try (var file = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                    var buffer = ByteBuffer.wrap(bytes); while (buffer.hasRemaining()) file.write(buffer); file.force(true);
                }
                faults.check(FailureInjector.Point.BEFORE_QUEUE_REPLACE);
                Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                entries = Map.copyOf(next); nextSequence = sequence;
            } finally { Files.deleteIfExists(temporary); }
        }
    }
    private static void validate(Map<String, QueueEntry> entries, long next) throws IOException {
        Set<Long> sequences = new HashSet<>(), submissions = new HashSet<>(); int waiting = 0, claimed = 0;
        if (next < 1 || entries.size() > 10000) throw new IOException("Queue journal limit/sequence invalid.");
        for (var entry : entries.values()) {
            if (entry.sequence() >= next || !sequences.add(entry.sequence()) || !submissions.add(entry.submissionSequence())) throw new IOException("Invalid/duplicate queue sequence.");
            if (entry.reservesDestination()) waiting++; // Includes the active claim so a pause can always retain membership.
            if (entry.state() == QueueEntry.State.CLAIMED) claimed++;
        }
        if (waiting > 1000 || claimed > ExecutionSettings.MAX_CONCURRENCY) throw new IOException("Queue capacity exceeded (1,000 live entries, bounded claims).");
    }
}
