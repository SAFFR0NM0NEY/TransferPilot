package com.transferpilot.download;

import java.util.ArrayList;
import java.util.List;

/** One-shot, thread-safe cancellation. Use a fresh token for each operation. */
public final class CancellationToken {
    private boolean cancelled;
    private final List<Runnable> listeners = new ArrayList<>();

    public void cancel() {
        List<Runnable> pending;
        synchronized (this) {
            if (cancelled) return;
            cancelled = true;
            pending = List.copyOf(listeners);
            listeners.clear();
        }
        pending.forEach(Runnable::run);
    }

    public synchronized boolean isCancelled() { return cancelled; }

    synchronized Registration onCancel(Runnable listener) {
        if (cancelled) listener.run();
        else listeners.add(listener);
        return () -> { synchronized (this) { listeners.remove(listener); } };
    }

    interface Registration extends AutoCloseable { @Override void close(); }
}
