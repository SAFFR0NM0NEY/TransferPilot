package com.transferpilot.jobs;

import com.transferpilot.download.DownloadRequest;
import java.nio.file.Path;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Schema values are strings/primitive values so the JSON representation is explicit. */
public record DownloadJob(String id, String source, String destination, String createdAt, String updatedAt,
                          JobStatus status, String expectedSha256, long timeoutNanos, int maxRedirects,
                          String attemptId, String stagingPath, String ownershipPath, Long verifiedBytes,
                          String verifiedSha256, String diagnostic) {
    public DownloadJob {
        UUID.fromString(id);
        var request = new DownloadRequest(URI.create(source), Path.of(destination), expectedSha256,
                Duration.ofNanos(timeoutNanos), maxRedirects);
        if (!Path.of(destination).isAbsolute() || !request.destination().toString().equals(destination))
            throw new IllegalArgumentException("Stored destination must be absolute and normalized.");
        if (!Objects.equals(request.expectedSha256(), expectedSha256)) throw new IllegalArgumentException("Checksum must be normalized.");
        if (Instant.parse(updatedAt).isBefore(Instant.parse(createdAt))) throw new IllegalArgumentException("Invalid timestamps.");
        Objects.requireNonNull(status, "status");
        if (attemptId != null) UUID.fromString(attemptId);
        if ((stagingPath == null) != (ownershipPath == null)) throw new IllegalArgumentException("Incomplete staging identity.");
        if (stagingPath != null) {
            Path staging = Path.of(stagingPath);
            if (!staging.isAbsolute() || !staging.normalize().equals(staging)
                    || staging.equals(Path.of(destination)) || Path.of(ownershipPath).equals(Path.of(destination))
                    || !staging.getParent().equals(Path.of(destination).getParent())
                    || !staging.getFileName().toString().matches("\\.transferpilot-[A-Za-z0-9-]+\\.part")
                    || !ownershipPath.equals(stagingPath + ".owner") || attemptId == null)
                throw new IllegalArgumentException("Invalid managed staging path or identity.");
        }
        if ((verifiedBytes == null) != (verifiedSha256 == null) || (verifiedBytes != null && verifiedBytes < 0)
                || (verifiedSha256 != null && !verifiedSha256.matches("[0-9a-f]{64}")))
            throw new IllegalArgumentException("Invalid verified content evidence.");
        if (verifiedSha256 != null && expectedSha256 != null && !verifiedSha256.equals(expectedSha256))
            throw new IllegalArgumentException("Verified checksum differs from requested checksum.");
        if ((status == JobStatus.PUBLISHING || status == JobStatus.COMPLETED)
                && (stagingPath == null || verifiedBytes == null)) throw new IllegalArgumentException("Completion requires ownership and content evidence.");
        if (java.util.Set.of(JobStatus.DOWNLOADING, JobStatus.PAUSE_REQUESTED, JobStatus.PAUSED, JobStatus.RESUME_REQUESTED, JobStatus.VERIFYING).contains(status)
                && attemptId == null) throw new IllegalArgumentException("Missing attempt identity.");
        if (java.util.Set.of(JobStatus.PAUSED, JobStatus.PAUSE_REQUESTED, JobStatus.RESUME_REQUESTED, JobStatus.VERIFYING).contains(status)
                && stagingPath == null) throw new IllegalArgumentException("Resumable state requires recorded staging.");
        if (diagnostic != null && diagnostic.length() > 2048) throw new IllegalArgumentException("Diagnostic too long.");
    }

    public static DownloadJob create(DownloadRequest request) {
        return create(UUID.randomUUID().toString(), request);
    }
    static DownloadJob create(String id, DownloadRequest request) {
        String now = Instant.now().toString();
        return new DownloadJob(id, request.source().toString(), request.destination().toString(),
                now, now, JobStatus.CREATED, request.expectedSha256(), request.timeout().toNanos(), request.maxRedirects(),
                null, null, null, null, null, null);
    }

    public DownloadRequest request() {
        return new DownloadRequest(URI.create(source), Path.of(destination), expectedSha256, Duration.ofNanos(timeoutNanos), maxRedirects);
    }

    public DownloadJob begin() {
        status.requireTransition(JobStatus.DOWNLOADING);
        return copy(JobStatus.DOWNLOADING, UUID.randomUUID().toString(), null, null, null, null, null);
    }

    public DownloadJob staged(Path staging, String ownership) {
        if (status != JobStatus.DOWNLOADING) throw new IllegalStateException("Not downloading.");
        return copy(status, attemptId, staging.toString(), ownership, null, null, null);
    }

    public DownloadJob prepared(long bytes, String hash) {
        status.requireTransition(JobStatus.PUBLISHING);
        return copy(JobStatus.PUBLISHING, attemptId, stagingPath, ownershipPath, bytes, hash, null);
    }

    public DownloadJob transition(JobStatus next, String note) {
        status.requireTransition(next);
        return copy(next, attemptId, stagingPath, ownershipPath, verifiedBytes, verifiedSha256, note);
    }

    private DownloadJob copy(JobStatus next, String attempt, String stage, String ownership, Long bytes, String hash, String note) {
        Instant now = Instant.now();
        if (now.isBefore(Instant.parse(updatedAt))) now = Instant.parse(updatedAt);
        return new DownloadJob(id, source, destination, createdAt, now.toString(), next, expectedSha256, timeoutNanos,
                maxRedirects, attempt, stage, ownership, bytes, hash, note);
    }
}
