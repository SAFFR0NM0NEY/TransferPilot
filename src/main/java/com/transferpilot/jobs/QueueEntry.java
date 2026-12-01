package com.transferpilot.jobs;

import com.transferpilot.download.DownloadRequest;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;

/** Durable queue intent, separate from transfer state. No partial is allocated at admission. */
public record QueueEntry(String id, String source, String destination, String expectedSha256,
                         long timeoutNanos, int maxRedirects, long submissionSequence, long sequence,
                         Action action, boolean handoff, State state, long generation, String token, String diagnostic) {
    public enum Action { NEW, RESUME }
    public enum State { WAITING, HELD, CLAIMED, FINISHED, CANCELLED, REMOVED, RECOVERY_HOLD }
    public QueueEntry {
        UUID.fromString(id); Objects.requireNonNull(action); Objects.requireNonNull(state);
        DownloadRequest validated = new DownloadRequest(URI.create(source), Path.of(destination), expectedSha256, Duration.ofNanos(timeoutNanos), maxRedirects);
        if (!validated.destination().toString().equals(destination) || !Objects.equals(expectedSha256, validated.expectedSha256())
                || submissionSequence < 1 || sequence < submissionSequence || generation < 0
                || (generation == 0) != (token == null) || state == State.CLAIMED && token == null
                || diagnostic != null && diagnostic.length() > 512) throw new IllegalArgumentException("Invalid queue entry.");
        if (token != null) UUID.fromString(token);
    }
    static QueueEntry submitted(String id, DownloadRequest request, long sequence, boolean handoff) {
        return new QueueEntry(id, request.source().toString(), request.destination().toString(), request.expectedSha256(),
                request.timeout().toNanos(), request.maxRedirects(), sequence, sequence, Action.NEW, handoff, State.WAITING, 0, null, null);
    }
    public DownloadRequest request() { return new DownloadRequest(URI.create(source), Path.of(destination), expectedSha256, Duration.ofNanos(timeoutNanos), maxRedirects); }
    QueueEntry state(State next, String note) { return copy(sequence, action, next, generation, token, note); }
    QueueEntry enqueue(long next, Action action) { return copy(next, action, State.WAITING, generation, token, null); }
    QueueEntry claim() { return copy(sequence, action, State.CLAIMED, Math.incrementExact(generation), UUID.randomUUID().toString(), null); }
    private QueueEntry copy(long sequence, Action action, State state, long generation, String token, String note) {
        return new QueueEntry(id, source, destination, expectedSha256, timeoutNanos, maxRedirects, submissionSequence, sequence, action, handoff, state, generation, token, note);
    }
    boolean reservesDestination() { return Set.of(State.WAITING, State.HELD, State.CLAIMED, State.RECOVERY_HOLD).contains(state); }
}
