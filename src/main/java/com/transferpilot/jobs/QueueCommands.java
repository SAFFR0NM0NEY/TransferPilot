package com.transferpilot.jobs;

import com.transferpilot.download.DownloadRequest;
import java.time.Duration;
import java.util.concurrent.*;

/** Bounded background facade. Cancelling a returned future view never cancels its command or download. */
public final class QueueCommands {
    private final DownloadQueueService service;
    private final ThreadPoolExecutor executor = new ThreadPoolExecutor(2, 2, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(64), r -> { Thread thread = new Thread(r, "transferpilot-api-command"); thread.setDaemon(true); return thread; });
    QueueCommands(DownloadQueueService service) { this.service = service; }
    @FunctionalInterface private interface Work<T> { T run() throws Exception; }
    private <T> CompletionStage<T> run(Work<T> work) {
        CompletableFuture<T> reply = new CompletableFuture<>();
        try { executor.execute(() -> { try { reply.complete(work.run()); } catch (Throwable error) { reply.completeExceptionally(error); } }); }
        catch (RejectedExecutionException full) { reply.completeExceptionally(new IllegalStateException("Async command capacity exhausted or service closing.")); }
        return reply.minimalCompletionStage();
    }
    public CompletionStage<String> submit(DownloadRequest request, boolean handoff) { return run(() -> service.submit(request, handoff)); }
    public CompletionStage<DownloadQueueService.CommandResult> start() { return run(service::start); }
    public CompletionStage<DownloadQueueService.CommandResult> pause(String id) { return run(() -> service.pause(id)); }
    public CompletionStage<DownloadQueueService.CommandResult> resume(String id) { return run(() -> service.resume(id)); }
    public CompletionStage<DownloadQueueService.CommandResult> retry(String id) { return run(() -> service.retry(id)); }
    public CompletionStage<DownloadQueueService.CommandResult> cancel(String id) { return run(() -> service.cancel(id)); }
    public CompletionStage<DownloadQueueService.CommandResult> remove(String id) { return run(() -> service.remove(id)); }
    public CompletionStage<DownloadQueueService.CommandResult> setConcurrency(int limit) { return run(() -> service.setConcurrency(limit)); }
    /** Read-only filesystem inspection; callers must never wait on this stage from a UI thread. */
    public CompletionStage<PersistentDownloads.RetainedStorage> retainedStorage() { return run(service::retainedStorage); }
    public CompletionStage<DownloadQueueService.ShutdownResult> shutdown(Duration grace) { return run(() -> service.shutdown(grace)); }
    void close() { executor.shutdown(); }
}
