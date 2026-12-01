package com.transferpilot.jobs;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.*;
import java.util.*;
import static java.nio.file.StandardOpenOption.*;

/** Single-writer, versioned snapshots. Memory changes only after replacement succeeds. */
public final class JobStore implements AutoCloseable {
    public static final int SCHEMA_VERSION = 1;
    private static final long MAX_STATE_BYTES = 16 * 1024 * 1024;
    private final ObjectMapper json = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES).build();
    private final Path directory;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private final FailureInjector faults;
    private Map<String, DownloadJob> jobs = Map.of();
    private boolean closed;
    private IOException metadataFailure;

    public record Snapshot(int schemaVersion, List<DownloadJob> jobs) { }

    public JobStore(Path directory) throws IOException { this(directory, FailureInjector.NONE); }

    public JobStore(Path directory, FailureInjector faults) throws IOException {
        Files.createDirectories(directory);
        this.directory = directory.toRealPath();
        this.faults = Objects.requireNonNull(faults);
        boolean previouslyOpened = Files.exists(this.directory.resolve("writer.lock"), LinkOption.NOFOLLOW_LINKS);
        lockChannel = FileChannel.open(this.directory.resolve("writer.lock"), CREATE, WRITE, LinkOption.NOFOLLOW_LINKS);
        FileLock acquired = null;
        try {
            try { acquired = lockChannel.tryLock(); }
            catch (OverlappingFileLockException error) { throw new IOException("TransferPilot data directory already has a writer.", error); }
            if (acquired == null) throw new IOException("TransferPilot data directory already has a writer.");
            lock = acquired;
            Path state = statePath();
            if (Files.exists(state, LinkOption.NOFOLLOW_LINKS)) jobs = load(state);
            else {
                if (previouslyOpened || !checkpointRemnants().isEmpty())
                    throw new IOException("State is missing from a previously used or interrupted data directory; manual inspection required.");
                write(Map.of());
            }
        } catch (Exception error) {
            if (acquired != null) acquired.release();
            lockChannel.close();
            if (error instanceof IOException io) throw io;
            throw new IOException("Cannot open TransferPilot state.", error);
        }
    }

    public Path directory() { return directory; }
    public Path statePath() { return directory.resolve("jobs.json"); }

    public synchronized List<DownloadJob> list() { ensureOpen(); return List.copyOf(jobs.values()); }
    public synchronized DownloadJob get(String id) {
        ensureOpen();
        DownloadJob job = jobs.get(id);
        if (job == null) throw new IllegalArgumentException("Unknown job identifier.");
        return job;
    }

    public synchronized void save(DownloadJob job) throws IOException {
        ensureOpen();
        DownloadJob previous = jobs.get(job.id());
        if (previous != null) {
            previous.status().requireTransition(job.status());
            if (!previous.source().equals(job.source()) || !previous.destination().equals(job.destination())
                    || !previous.createdAt().equals(job.createdAt())
                    || !Objects.equals(previous.expectedSha256(), job.expectedSha256())
                    || previous.timeoutNanos() != job.timeoutNanos() || previous.maxRedirects() != job.maxRedirects())
                throw new IllegalArgumentException("Stable job identity changed.");
        }
        var next = new LinkedHashMap<>(jobs);
        next.put(job.id(), job);
        if (next.size() > 10000) throw new IOException("Job limit reached (10,000).");
        try { write(next); }
        catch (IOException error) { metadataFailure = error; throw error; }
        jobs = Collections.unmodifiableMap(next);
    }
    synchronized void recordMetadataFailure(IOException error) { metadataFailure = error; }
    synchronized boolean metadataFailed() { return metadataFailure != null; }

    /** Compare the full immutable committed record before applying a prepared update. */
    public synchronized DownloadJob saveChecked(DownloadJob expected, DownloadJob next) throws IOException {
        if (!Objects.equals(jobs.get(next.id()), expected)) throw new IOException("Stale job update rejected.");
        save(next); return next;
    }
    public synchronized DownloadJob transition(String id, JobStatus next, String diagnostic) throws IOException {
        DownloadJob previous = get(id); return saveChecked(previous, previous.transition(next, diagnostic));
    }

    public List<Path> checkpointRemnants() throws IOException {
        try (var files = Files.list(directory)) {
            return files.filter(p -> p.getFileName().toString().startsWith("jobs-") && p.toString().endsWith(".tmp")).toList();
        }
    }

    private Map<String, DownloadJob> load(Path state) throws IOException {
        if (!Files.isRegularFile(state, LinkOption.NOFOLLOW_LINKS) || Files.size(state) > MAX_STATE_BYTES)
            throw new IOException("State must be a regular file within the 16 MiB limit.");
        try {
            var tree = json.readTree(Files.readAllBytes(state));
            if (tree == null || !tree.isObject() || !tree.path("schemaVersion").isIntegralNumber()
                    || !tree.path("schemaVersion").canConvertToInt() || tree.path("schemaVersion").intValue() != SCHEMA_VERSION)
                throw new IOException("Unsupported or missing state schema version; no migration performed.");
            Snapshot snapshot = json.treeToValue(tree, Snapshot.class);
            if (snapshot.jobs() == null || snapshot.jobs().size() > 10000) throw new IOException("Invalid stored job collection.");
            Map<String, DownloadJob> loaded = new LinkedHashMap<>();
            for (DownloadJob job : snapshot.jobs()) {
                if (job == null || loaded.putIfAbsent(job.id(), job) != null) throw new IOException("Null or duplicate stored job.");
            }
            return Collections.unmodifiableMap(loaded);
        } catch (RuntimeException error) { throw new IOException("Invalid stored job data; original state preserved.", error); }
    }

    private void write(Map<String, DownloadJob> next) throws IOException {
        byte[] bytes = json.writerWithDefaultPrettyPrinter().writeValueAsBytes(new Snapshot(SCHEMA_VERSION, List.copyOf(next.values())));
        if (bytes.length > MAX_STATE_BYTES) throw new IOException("State exceeds 16 MiB.");
        Path temporary = Files.createTempFile(directory, "jobs-", ".tmp");
        try {
            try (var channel = FileChannel.open(temporary, WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) channel.write(buffer);
                channel.force(true);
            }
            faults.check(FailureInjector.Point.BEFORE_STATE_REPLACE);
            // Replacement is intentional for OUR snapshot; never used to publish a download.
            Files.move(temporary, statePath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temporary); }
    }

    private void ensureOpen() { if (closed) throw new IllegalStateException("Store is closed."); }
    @Override public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        try { lock.release(); } finally { lockChannel.close(); }
        // Never unlink the lock file: another process may already have opened it.
    }
}
