package com.transferpilot.download;

import java.util.concurrent.atomic.AtomicReference;

/** Non-callback observation sink. No user code, filesystem access or notification work. */
public final class TransferProgress {
    public record Sample(long restoredBytes, long receivedBytes, Long totalBytes, long segment, long startedNanos, boolean streaming) { }
    private final AtomicReference<Sample> current = new AtomicReference<>();
    private long segment;
    public Sample sample() { return current.get(); }
    public void begin(long restored, Long total, long now) {
        current.set(new Sample(restored, restored, total, ++segment, now, true));
    }
    public void written(long bytes) {
        Sample previous = current.get();
        if (previous != null) current.set(new Sample(previous.restoredBytes(), bytes, previous.totalBytes(), previous.segment(), previous.startedNanos(), true));
    }
    public void stopped(long actualBytes) {
        Sample previous = current.get();
        if (previous != null) current.set(new Sample(Math.min(previous.restoredBytes(), actualBytes), actualBytes,
                previous.totalBytes(), previous.segment(), previous.startedNanos(), false));
    }
}
