package com.transferpilot.jobs;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.transferpilot.filesystem.WindowsFileIdentity;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;

/** Optional, independently versioned opt-in contract journal. Covered by JobStore's lifetime lock. */
final class HandoffJournal {
    enum Phase { PLANNED, READY, HANDED_OFF, RELEASED }
    record Entry(String jobId, String attemptId, String stagingPath, String ownershipPath,
                 WindowsFileIdentity identity, Phase phase) {
        Entry {
            UUID.fromString(jobId); UUID.fromString(attemptId); Objects.requireNonNull(phase);
            if (phase == Phase.PLANNED) {
                if (identity != null || stagingPath != null || ownershipPath != null) throw new IllegalArgumentException("Invalid handoff plan.");
            } else if (identity == null || stagingPath == null || !Objects.equals(ownershipPath, stagingPath + ".owner"))
                throw new IllegalArgumentException("Incomplete handoff identity.");
        }
        boolean matches(DownloadJob job) {
            return jobId.equals(job.id()) && attemptId.equals(job.attemptId())
                    && (phase == Phase.PLANNED || Objects.equals(stagingPath, job.stagingPath()) && Objects.equals(ownershipPath, job.ownershipPath()));
        }
        Entry phase(Phase next) { return new Entry(jobId, attemptId, stagingPath, ownershipPath, identity, next); }
    }
    record Snapshot(int schemaVersion, List<Entry> entries) { }
    private final Path path;
    private final FailureInjector faults;
    private final Object metadataLock;
    private final ObjectMapper json = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES).enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS).build();
    private Map<String, Entry> entries = new LinkedHashMap<>();

    HandoffJournal(Path directory, FailureInjector faults) throws IOException { this(directory, faults, new Object()); }
    HandoffJournal(Path directory, FailureInjector faults, Object metadataLock) throws IOException {
        this.metadataLock = Objects.requireNonNull(metadataLock);
        path = directory.resolve("handoffs.json"); this.faults = faults;
        boolean remnants;
        try (var stream = Files.newDirectoryStream(directory, "handoffs-*.tmp")) { remnants = stream.iterator().hasNext(); }
        if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
            if (remnants || Files.exists(directory.resolve("handoff-contract-v1"), LinkOption.NOFOLLOW_LINKS))
                throw new IOException("Missing previously used handoff journal; inspection required.");
            return;
        }
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) > 16 * 1024 * 1024)
            throw new IOException("Invalid handoff journal file.");
        try {
            Snapshot snapshot = json.readValue(Files.readAllBytes(path), Snapshot.class);
            if (snapshot.schemaVersion() != 1 || snapshot.entries() == null || snapshot.entries().size() > 10000)
                throw new IOException("Unsupported handoff journal schema.");
            for (Entry entry : snapshot.entries())
                if (entry == null || entries.putIfAbsent(entry.jobId(), entry) != null) throw new IOException("Invalid duplicate/null handoff entry.");
        } catch (RuntimeException error) { throw new IOException("Invalid handoff journal; not reset.", error); }
    }
    Entry get(String id) { synchronized (metadataLock) { return entries.get(id); } }
    List<Entry> entries() { synchronized (metadataLock) { return List.copyOf(entries.values()); } }

    void save(Entry entry) throws IOException {
        synchronized (metadataLock) {
            try { saveLocked(entry); }
            catch (IOException error) { if (metadataLock instanceof JobStore store) store.recordMetadataFailure(error); throw error; }
        }
    }
    private void saveLocked(Entry entry) throws IOException {
        if (metadataLock instanceof JobStore store && !entry.matches(store.get(entry.jobId())))
            throw new IOException("Stale journal attempt rejected.");
        Entry previous = entries.get(entry.jobId());
        if (previous != null && previous.attemptId().equals(entry.attemptId())) {
            if (entry.phase().ordinal() < previous.phase().ordinal()
                    || entry.phase().ordinal() > previous.phase().ordinal() + 1
                    || previous.phase() != Phase.PLANNED && (!Objects.equals(previous.identity(), entry.identity())
                    || !Objects.equals(previous.stagingPath(), entry.stagingPath()) || !Objects.equals(previous.ownershipPath(), entry.ownershipPath())))
                throw new IOException("Stale/invalid handoff phase update rejected.");
        }
        Path marker = path.resolveSibling("handoff-contract-v1");
        if (!Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
            try (var channel = FileChannel.open(marker, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                channel.write(ByteBuffer.wrap("TransferPilot handoff journal version 1\n".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
                channel.force(true);
            }
        }
        var next = new LinkedHashMap<>(entries); next.put(entry.jobId(), entry);
        byte[] bytes = json.writerWithDefaultPrettyPrinter().writeValueAsBytes(new Snapshot(1, List.copyOf(next.values())));
        if (next.size() > 10000 || bytes.length > 16 * 1024 * 1024) throw new IOException("Handoff journal limit exceeded.");
        Path temporary = Files.createTempFile(path.getParent(), "handoffs-", ".tmp");
        try {
            try (var channel = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                var buffer = ByteBuffer.wrap(bytes); while (buffer.hasRemaining()) channel.write(buffer); channel.force(true);
            }
            faults.check(FailureInjector.Point.BEFORE_HANDOFF_REPLACE);
            Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            entries = next;
        } finally { Files.deleteIfExists(temporary); }
    }
}
