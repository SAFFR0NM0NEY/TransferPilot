package com.transferpilot.jobs;

import java.util.List;

/** Ordinary UI data: deliberately excludes source URLs, raw diagnostics and mutable engine objects. */
public record ProgressSnapshot(long revision, QueueSummary queue, List<JobProgress> jobs, boolean observabilityDegraded) {
    public ProgressSnapshot { jobs = List.copyOf(jobs); }
    public enum State { WAITING, HELD, PREPARING, DOWNLOADING, PAUSE_REQUESTED, PAUSED, RESUME_REQUESTED,
        VERIFYING, PUBLISHING, COMPLETED, FAILED, INTERRUPTED, CANCELLED, CONFLICT, REMOVED, RECOVERY_HOLD }
    public record QueueSummary(DownloadQueueService.ServiceState state, int waiting, int active, int held,
                               int completed, int failed, int concurrency, boolean dispatchEnabled,
                               boolean shuttingDown, boolean degraded) { }
    public record Actions(boolean pause, boolean resume, boolean retry, boolean cancel, boolean remove) { }
    public record JobProgress(String id, String filename, State state, int position, long executionGeneration,
                              long representation, long bytesReceived, long confirmedBytes, long restoredBytes,
                              long newlyReceivedBytes, Long totalBytes, Double percentage, double bytesPerSecond,
                              Long etaSeconds, boolean completed, String failureCode, String information, Actions actions) { }
}
