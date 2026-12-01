package com.transferpilot.jobs;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;

/** Four isolated listeners, one pending full snapshot each, one five-Hz sampler. */
final class ProgressNotifications implements AutoCloseable {
    private final Supplier<ProgressSnapshot> latest;
    private final Set<Listener> listeners = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean failed = new AtomicBoolean();
    private final ScheduledExecutorService timer;
    private boolean closed;
    ProgressNotifications(Supplier<ProgressSnapshot> latest) {
        this(latest, true);
    }
    ProgressNotifications(Supplier<ProgressSnapshot> latest, boolean automatic) {
        this.latest = latest;
        timer = Executors.newSingleThreadScheduledExecutor(r -> { Thread thread = new Thread(r, "transferpilot-progress-clock"); thread.setDaemon(true); return thread; });
        if (automatic) timer.scheduleWithFixedDelay(this::tick, 0, 200, TimeUnit.MILLISECONDS);
    }
    synchronized DownloadQueueService.Subscription subscribe(Consumer<ProgressSnapshot> callback) {
        Objects.requireNonNull(callback);
        if (closed) throw new IllegalStateException("Progress subscriptions closed.");
        // Retired but still executing callbacks keep their slots: unsubscribe cannot create unbounded stuck threads.
        if (listeners.size() >= 4) throw new IllegalStateException("At most four progress listeners may be outstanding.");
        Listener listener = new Listener(callback); listeners.add(listener); listener.thread.start(); return listener;
    }
    void tick() {
        try { ProgressSnapshot snapshot = latest.get(); if (snapshot != null) for (Listener listener : listeners) listener.offer(snapshot); }
        catch (Throwable error) { failed.set(true); }
    }
    boolean failed() { return failed.get(); }
    boolean deliveryThread() { return listeners.stream().anyMatch(listener -> listener.thread == Thread.currentThread()); }
    boolean terminated() { return timer.isTerminated() && listeners.isEmpty(); }
    boolean await(long deadline) throws InterruptedException {
        while (!terminated() && System.nanoTime() - deadline < 0) Thread.sleep(5);
        if (!terminated()) failed.set(true);
        return terminated();
    }
    int pending() { return listeners.stream().mapToInt(listener -> listener.pending.get() == null ? 0 : 1).sum(); }
    @Override public synchronized void close() {
        if (closed) return; closed = true; timer.shutdownNow(); for (Listener listener : listeners) listener.close();
    }
    private final class Listener implements DownloadQueueService.Subscription {
        private final Consumer<ProgressSnapshot> callback;
        private final AtomicReference<ProgressSnapshot> pending = new AtomicReference<>();
        private final Object signal = new Object();
        private final Thread thread;
        private volatile boolean stopped;
        private long delivered;
        private long lastDelivery;
        private boolean hasDelivered;
        Listener(Consumer<ProgressSnapshot> callback) {
            this.callback = callback;
            thread = new Thread(this::deliver, "transferpilot-progress-listener"); thread.setDaemon(true);
        }
        void offer(ProgressSnapshot snapshot) {
            synchronized (signal) {
                if (stopped || snapshot.revision() <= delivered) return;
                pending.updateAndGet(previous -> previous == null || previous.revision() < snapshot.revision() ? snapshot : previous); signal.notifyAll();
            }
        }
        void deliver() {
            try {
                while (true) {
                    ProgressSnapshot snapshot;
                    synchronized (signal) {
                        while (!stopped && pending.get() == null) signal.wait();
                        if (stopped) return;
                        long delay = SpeedSampler.INTERVAL_NANOS - (System.nanoTime() - lastDelivery);
                        if (hasDelivered && delay > 0) { TimeUnit.NANOSECONDS.timedWait(signal, delay); continue; }
                        snapshot = pending.getAndSet(null);
                        if (snapshot.revision() <= delivered) continue;
                        delivered = snapshot.revision();
                        lastDelivery = System.nanoTime(); hasDelivered = true;
                    }
                    callback.accept(snapshot); // No engine, repository, publisher or subscription lock is held.
                }
            } catch (InterruptedException interrupted) { if (!stopped) failed.set(true); Thread.currentThread().interrupt(); }
            catch (Throwable error) { failed.set(true); }
            finally { stopped = true; pending.set(null); listeners.remove(this); }
        }
        @Override public void close() {
            synchronized (signal) { stopped = true; pending.set(null); signal.notifyAll(); }
            if (thread != Thread.currentThread()) thread.interrupt();
        }
    }
}
