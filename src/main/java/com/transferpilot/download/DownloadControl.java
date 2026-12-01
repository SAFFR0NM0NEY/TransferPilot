package com.transferpilot.download;

import java.io.IOException;

/** One invocation, one stream. The result, not the request method, confirms a pause/cancellation. */
public final class DownloadControl {
    public enum Stop { NONE, PAUSE, CANCEL }
    @FunctionalInterface public interface PauseCheckpoint { void persist() throws IOException; }
    private final CancellationToken transport = new CancellationToken();
    private final TransferProgress progress = new TransferProgress();
    TransferProgress progressSink() { return progress; }
    public TransferProgress.Sample progressSample() { return progress.sample(); }
    private Stop stop = Stop.NONE;
    private boolean active, finished;
    private String jobId;
    private PauseCheckpoint pauseCheckpoint;

    public synchronized boolean pause() throws IOException {
        if (!active || stop != Stop.NONE) return false;
        pauseCheckpoint.persist(); // Failed request persistence leaves the stream running.
        stop = Stop.PAUSE;
        transport.cancel();
        return true;
    }
    public synchronized boolean cancel() {
        if (finished || stop == Stop.CANCEL) return false;
        stop = Stop.CANCEL; transport.cancel(); return true;
    }
    public synchronized Stop stop() { return stop; }
    public synchronized String jobId() { return jobId; }
    public CancellationToken transport() { return transport; }
    public synchronized void bind(String id, PauseCheckpoint checkpoint) {
        if (active || finished) throw new IllegalStateException("Use a fresh control for each start/resume.");
        jobId = id; pauseCheckpoint = checkpoint; active = true;
    }
    /** Called while the service holds this monitor at its terminal/publication boundary. */
    public synchronized void finished() { active = false; finished = true; }
}
