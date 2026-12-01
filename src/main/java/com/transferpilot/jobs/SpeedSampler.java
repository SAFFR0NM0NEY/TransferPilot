package com.transferpilot.jobs;

import com.transferpilot.download.TransferProgress;

/** Coordinator-owned 200 ms interval sampler. Restored bytes never contribute to speed. */
final class SpeedSampler {
    static final long INTERVAL_NANOS = 200_000_000L;
    private long segment, lastTime, lastNetwork;
    private double rate;
    double sample(TransferProgress.Sample current, long now, boolean downloading) {
        if (current == null || !current.streaming() || !downloading) { rate = 0; return 0; }
        long network = Math.max(0, current.receivedBytes() - current.restoredBytes());
        if (segment != current.segment()) {
            segment = current.segment(); lastTime = current.startedNanos(); lastNetwork = 0; rate = 0;
        }
        long elapsed = now - lastTime;
        if (elapsed >= INTERVAL_NANOS) {
            rate = Math.max(0, network - lastNetwork) * 1_000_000_000.0 / elapsed;
            if (!Double.isFinite(rate)) rate = 0;
            lastTime = now; lastNetwork = network;
        }
        return rate;
    }
    static Double percentage(long received, Long total, boolean completed) {
        if (completed) return 100.0;
        if (total == null) return null;
        if (total == 0) return 0.0;
        return Math.max(0, Math.min(99.9, received * 100.0 / total));
    }
    static Long eta(long received, Long total, double speed, boolean downloading) {
        if (!downloading || total == null || total <= received || !Double.isFinite(speed) || speed <= 0) return null;
        double seconds = Math.ceil((total - received) / speed);
        return seconds >= Long.MAX_VALUE ? null : (long)seconds;
    }
}
