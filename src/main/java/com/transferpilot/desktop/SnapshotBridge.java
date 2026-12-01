package com.transferpilot.desktop;

import com.transferpilot.jobs.ProgressSnapshot;
import java.util.function.Consumer;

/** One pending UI runnable, latest immutable frame, monotonic revision guard, explicit disposal. */
public final class SnapshotBridge implements Consumer<ProgressSnapshot>, AutoCloseable {
    private final Consumer<Runnable> dispatch;
    private final Consumer<ProgressSnapshot> render;
    private ProgressSnapshot latest;
    private boolean pending, closed;
    private long seen = -1;
    public SnapshotBridge(Consumer<Runnable> dispatch, Consumer<ProgressSnapshot> render) {
        this.dispatch = dispatch; this.render = render;
    }
    @Override public synchronized void accept(ProgressSnapshot snapshot) {
        if (closed || snapshot.revision() <= seen) return;
        seen = snapshot.revision(); latest = snapshot;
        if (!pending) { pending = true; dispatch.accept(this::drain); }
    }
    private void drain() {
        ProgressSnapshot frame;
        synchronized (this) { if (closed) { pending = false; return; } frame = latest; latest = null; }
        try { render.accept(frame); }
        finally {
            synchronized (this) {
                pending = false;
                if (!closed && latest != null) { pending = true; dispatch.accept(this::drain); }
            }
        }
    }
    @Override public synchronized void close() { closed = true; latest = null; }
}
