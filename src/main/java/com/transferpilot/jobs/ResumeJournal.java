package com.transferpilot.jobs;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.transferpilot.download.RemoteResource;
import com.transferpilot.filesystem.WindowsFileIdentity;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;

/** New optional schema; never rewrites legacy jobs into resumable jobs. Covered by the JobStore lock. */
final class ResumeJournal {
    record Entry(String jobId, String attemptId, String stagingPath, String ownershipPath,
                 WindowsFileIdentity identity, long confirmedBytes, String prefixSha256,
                 RemoteResource remote, boolean handoff, String reason) {
        Entry {
            UUID.fromString(jobId); UUID.fromString(attemptId); Objects.requireNonNull(identity);
            Path stage = Path.of(stagingPath);
            if (!stage.isAbsolute() || !stage.normalize().equals(stage) || !stage.getFileName().toString().matches("\\.transferpilot-[A-Za-z0-9-]+\\.part")
                    || !Objects.equals(ownershipPath, stagingPath + ".owner") || confirmedBytes < 0
                    || prefixSha256 == null || !prefixSha256.matches("[0-9a-f]{64}")
                    || remote != null && remote.totalLength() != null && confirmedBytes > remote.totalLength()
                    || reason != null && reason.length() > 512) throw new IllegalArgumentException("Invalid resume checkpoint.");
        }
        boolean matches(DownloadJob job) {
            return jobId.equals(job.id()) && attemptId.equals(job.attemptId())
                    && stagingPath.equals(job.stagingPath()) && ownershipPath.equals(job.ownershipPath());
        }
        Entry progress(long bytes, String hash, RemoteResource resource, String note) {
            return new Entry(jobId, attemptId, stagingPath, ownershipPath, identity, bytes, hash, resource, handoff, note);
        }
    }
    record Snapshot(int schemaVersion, List<Entry> entries) { }
    private final Path directory;
    private final FailureInjector faults;
    private final Object metadataLock;
    private final ObjectMapper json = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES).enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS).build();
    private Map<String, Entry> entries = new LinkedHashMap<>();
    ResumeJournal(Path directory, FailureInjector faults) throws IOException { this(directory, faults, new Object()); }
    ResumeJournal(Path directory, FailureInjector faults, Object metadataLock) throws IOException {
        this.metadataLock = Objects.requireNonNull(metadataLock);
        this.directory = directory; this.faults = faults;
        Path path = directory.resolve("resumes.json");
        if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
            try (var remnants = Files.newDirectoryStream(directory, "resumes-*.tmp")) {
                if (Files.exists(directory.resolve("resume-contract-v1"), LinkOption.NOFOLLOW_LINKS) || remnants.iterator().hasNext())
                    throw new IOException("Resume journal missing from a previously used directory; inspection required.");
            }
            return;
        }
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) > 16 * 1024 * 1024) throw new IOException("Invalid resume journal file.");
        try {
            Snapshot snapshot = json.readValue(Files.readAllBytes(path), Snapshot.class);
            if (snapshot.schemaVersion() != 1 || snapshot.entries() == null || snapshot.entries().size() > 10000) throw new IOException("Unsupported resume schema.");
            for (Entry entry : snapshot.entries()) if (entry == null || entries.putIfAbsent(entry.jobId(), entry) != null) throw new IOException("Duplicate/null resume checkpoint.");
        } catch (RuntimeException error) { throw new IOException("Invalid resume data; original journal preserved.", error); }
    }
    Entry get(String id) { synchronized (metadataLock) { return entries.get(id); } }
    void save(Entry entry) throws IOException {
        synchronized (metadataLock) {
            try { saveLocked(entry); }
            catch (IOException error) { if (metadataLock instanceof JobStore store) store.recordMetadataFailure(error); throw error; }
        }
        faults.check(FailureInjector.Point.AFTER_RESUME_CHECKPOINT, entry.jobId());
    }
    private void saveLocked(Entry entry) throws IOException {
        if (metadataLock instanceof JobStore store && !entry.matches(store.get(entry.jobId())))
            throw new IOException("Stale journal attempt rejected.");
        Path marker = directory.resolve("resume-contract-v1");
        if (!Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
            try (var channel = FileChannel.open(marker, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                ByteBuffer bytes = ByteBuffer.wrap("TransferPilot resume journal version 1\n".getBytes(java.nio.charset.StandardCharsets.UTF_8));
                while (bytes.hasRemaining()) channel.write(bytes); channel.force(true);
            }
        }
        var next = new LinkedHashMap<>(entries); next.put(entry.jobId(), entry);
        byte[] data = json.writerWithDefaultPrettyPrinter().writeValueAsBytes(new Snapshot(1, List.copyOf(next.values())));
        if (next.size() > 10000 || data.length > 16 * 1024 * 1024) throw new IOException("Resume journal limit exceeded.");
        Path temporary = Files.createTempFile(directory, "resumes-", ".tmp");
        try {
            try (var channel = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                var buffer = ByteBuffer.wrap(data); while (buffer.hasRemaining()) channel.write(buffer); channel.force(true);
            }
            faults.check(FailureInjector.Point.BEFORE_RESUME_REPLACE, entry.jobId());
            Files.move(temporary, directory.resolve("resumes.json"), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            entries = next;
        } finally { Files.deleteIfExists(temporary); }
    }
}
