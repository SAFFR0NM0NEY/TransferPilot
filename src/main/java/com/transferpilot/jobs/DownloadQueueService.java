package com.transferpilot.jobs;

import com.transferpilot.download.*;
import java.io.IOException;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static com.transferpilot.jobs.QueueEntry.State.*;

/** Headless durable FIFO with per-job ownership and bounded parallel execution. */
public final class DownloadQueueService implements AutoCloseable {
    public enum ServiceState { STOPPED, RUNNING, DEGRADED, STOPPING, CLOSED }
    public enum CommandResult { ACCEPTED, APPLIED, ALREADY_TERMINAL }
    public interface Subscription extends AutoCloseable { @Override void close(); }
    public record JobSnapshot(String id, QueueEntry entry, DownloadJob transfer, int position, long confirmedBytes) { }
    public record Snapshot(ServiceState state, String diagnostic, String activeId, List<JobSnapshot> jobs, int concurrency, List<String> activeIds) {
        public Snapshot { jobs = List.copyOf(jobs); activeIds = List.copyOf(activeIds); }
    }
    public record ShutdownResult(boolean complete, Snapshot snapshot) { }
    private record Running(QueueEntry claim, DownloadControl control, AtomicBoolean pauseSent, AtomicBoolean cancelSent, AtomicReference<Termination> termination, SpeedSampler speed) {
        Running(QueueEntry claim, DownloadControl control) { this(claim, control, new AtomicBoolean(), new AtomicBoolean(), new AtomicReference<>(), new SpeedSampler()); }
    }
    record Termination(String id, String token, PersistentDownloads.Execution execution, Throwable error) { }
    @FunctionalInterface private interface Operation<T> { T run() throws Exception; }
    private record Command<T>(Operation<T> operation, CompletableFuture<T> reply) { }

    private final PersistentDownloads downloads;
    private final JobStore repository;
    private final QueueJournal queue;
    private final ExecutionSettings settings;
    private final FailureInjector faults;
    private final ArrayBlockingQueue<Command<?>> commands = new ArrayBlockingQueue<>(256);
    private final AtomicInteger workerNumber = new AtomicInteger();
    private final ExecutorService worker = new ThreadPoolExecutor(ExecutionSettings.MAX_CONCURRENCY, ExecutionSettings.MAX_CONCURRENCY, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(ExecutionSettings.MAX_CONCURRENCY), r -> new Thread(r, "transferpilot-queue-worker-" + workerNumber.incrementAndGet()));
    private final ExecutorService controls = new ThreadPoolExecutor(ExecutionSettings.MAX_CONCURRENCY, ExecutionSettings.MAX_CONCURRENCY, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(ExecutionSettings.MAX_CONCURRENCY * 2 + 1), r -> new Thread(r, "transferpilot-queue-control"));
    // One result slot per active execution; user commands cannot occupy these bounded slots.
    private final ConcurrentHashMap<String, Running> active = new ConcurrentHashMap<>();
    private final AtomicReference<Snapshot> published = new AtomicReference<>();
    private final AtomicReference<ProgressSnapshot> progressPublished = new AtomicReference<>();
    private final AtomicLong progressRevision = new AtomicLong();
    private final Map<String, String> lastErrors = new HashMap<>();
    private final Map<String, TransferProgress.Sample> lastSamples = new HashMap<>();
    private final QueueCommands asyncCommands = new QueueCommands(this);
    private ProgressNotifications notifications;
    private long lastPublication;
    private final AtomicReference<Throwable> controlFailure = new AtomicReference<>();
    private final AtomicReference<Throwable> closeFailure = new AtomicReference<>();
    private final AtomicBoolean resourcesClosed = new AtomicBoolean();
    private final AtomicBoolean shutdownRequested = new AtomicBoolean();
    private final CountDownLatch closed = new CountDownLatch(1);
    private final Thread coordinator;
    private ServiceState state = ServiceState.STOPPED;
    private String diagnostic;
    private boolean stopping, closing;

    public DownloadQueueService(Path directory) throws IOException { this(directory, FailureInjector.NONE); }
    public DownloadQueueService(Path directory, int initialConcurrency) throws IOException { this(directory, FailureInjector.NONE, initialConcurrency); }
    public DownloadQueueService(Path directory, FailureInjector faults) throws IOException { this(directory, faults, 2); }
    public DownloadQueueService(Path directory, FailureInjector faults, int initialConcurrency) throws IOException {
        ExecutionSettings.validate(initialConcurrency);
        this.faults = Objects.requireNonNull(faults);
        downloads = new PersistentDownloads(directory, faults); repository = downloads.repository();
        try {
            queue = new QueueJournal(repository, faults);
            settings = new ExecutionSettings(repository, faults, initialConcurrency);
            recoverQueue(); publish();
            notifications = new ProgressNotifications(this::progress);
        } catch (Exception error) { downloads.close(); worker.shutdown(); controls.shutdown(); asyncCommands.close(); if (notifications != null) notifications.close(); throw error; }
        coordinator = new Thread(this::loop, "transferpilot-queue-coordinator"); coordinator.start();
    }
    public Snapshot snapshot() { return published.get(); }
    public Optional<JobSnapshot> job(String id) { return snapshot().jobs().stream().filter(job -> job.id().equals(id)).findFirst(); }

    /** Cached, immutable, URL-free UI view; never performs filesystem work. */
    public ProgressSnapshot progress() {
        if (notifications != null && notifications.failed()) {
            progressPublished.updateAndGet(previous -> previous == null || previous.observabilityDegraded() ? previous
                    : new ProgressSnapshot(progressRevision.incrementAndGet(), previous.queue(), previous.jobs(), true));
        }
        return progressPublished.get();
    }
    public Optional<ProgressSnapshot.JobProgress> progress(String id) { return progress().jobs().stream().filter(job -> job.id().equals(id)).findFirst(); }
    public Subscription subscribe(java.util.function.Consumer<ProgressSnapshot> listener) { return notifications.subscribe(listener); }
    public QueueCommands async() { return asyncCommands; }
    /** Existing read-only accounting, exposed to the async facade; not a transaction-wide disk-usage total. */
    PersistentDownloads.RetainedStorage retainedStorage() throws IOException {
        synchronized (downloads) {
            if (shutdownRequested.get() || resourcesClosed.get()) throw new IOException("Service is closing.");
            return downloads.retainedStorage();
        }
    }
    public void requestShutdown() { shutdownRequested.set(true); }
    public CommandResult retry(String id) throws IOException {
        ProgressSnapshot.JobProgress job = progress(id).orElseThrow(() -> new IllegalArgumentException("Unknown job."));
        if (!job.actions().retry()) throw new IllegalArgumentException("Retry is not supported in the current job state.");
        return resume(id);
    }

    /** Blocking metadata command; call off a UI thread. Return means the submission committed. */
    public String submit(DownloadRequest request, boolean handoff) throws IOException {
        return call(() -> {
            requireHealthy();
            requireCapacity();
            if (request.destination().getFileSystem() != FileSystems.getDefault()) throw new IllegalArgumentException("Default Windows filesystem required.");
            Path destination = request.destination().getParent().toRealPath().resolve(request.destination().getFileName());
            DownloadRequest canonical = new DownloadRequest(request.source(), destination, request.expectedSha256(), request.timeout(), request.maxRedirects());
            requireDestination(null, destination);
            QueueEntry entry = QueueEntry.submitted(UUID.randomUUID().toString(), canonical, queue.nextSequence(), handoff);
            commit(null, entry); return entry.id();
        });
    }
    public CommandResult start() throws IOException {
        return call(() -> { requireHealthy(); state = ServiceState.RUNNING; return CommandResult.APPLIED; });
    }
    public CommandResult setConcurrency(int limit) throws IOException {
        ExecutionSettings.validate(limit);
        return call(() -> {
            requireHealthy();
            if (limit < active.size()) throw new IllegalArgumentException("Concurrency cannot be lower than occupied execution slots.");
            settings.save(limit); return CommandResult.APPLIED;
        });
    }
    public CommandResult pause(String id) throws IOException {
        return call(() -> {
            requireHealthy(); QueueEntry entry = queue.get(id);
            if (isActive(id)) { if (!requestStop(active.get(id), false)) throw new IOException("Control mailbox full; retry pause."); return CommandResult.ACCEPTED; }
            if (entry.state() == HELD) return CommandResult.APPLIED;
            if (entry.state() != WAITING) throw new IllegalArgumentException("Only waiting or active work can be paused.");
            commit(entry, entry.state(HELD, "Held before dispatch; no execution started.")); return CommandResult.APPLIED;
        });
    }
    public CommandResult cancel(String id) throws IOException {
        return call(() -> {
            requireHealthy(); QueueEntry entry = queue.get(id);
            if (isActive(id)) { if (!requestStop(active.get(id), true)) throw new IOException("Control mailbox full; retry cancellation."); return CommandResult.ACCEPTED; }
            if (Set.of(FINISHED, CANCELLED, REMOVED).contains(entry.state())) return CommandResult.ALREADY_TERMINAL;
            commit(entry, entry.state(CANCELLED, "Queue membership cancelled; files/history preserved.")); return CommandResult.APPLIED;
        });
    }
    public CommandResult remove(String id) throws IOException {
        return call(() -> {
            requireHealthy(); QueueEntry entry = queue.get(id);
            if (isActive(id) || entry.state() == CLAIMED) throw new IllegalArgumentException("Cannot remove active or unresolved claimed work.");
            if (entry.state() == REMOVED) return CommandResult.APPLIED;
            commit(entry, entry.state(REMOVED, "Membership removed; history and evidence retained.")); return CommandResult.APPLIED;
        });
    }
    public CommandResult resume(String id) throws IOException {
        return call(() -> {
            requireHealthy();
            if (isActive(id)) throw new IllegalArgumentException("Job is still active; wait for confirmed termination.");
            QueueEntry entry = queue.list().stream().filter(e -> e.id().equals(id)).findFirst().orElse(null);
            DownloadJob job = findJob(id);
            if (entry != null && entry.state() == WAITING) return CommandResult.APPLIED;
            if (job != null && job.status() == JobStatus.COMPLETED) return CommandResult.ALREADY_TERMINAL;
            if (job != null && !Set.of(JobStatus.PAUSED, JobStatus.INTERRUPTED, JobStatus.FAILED, JobStatus.CANCELLED).contains(job.status()))
                throw new IllegalArgumentException("Transfer is not eligible for resume; evidence retained.");
            var evidence = job == null ? null : downloads.resumeEvidence(id);
            QueueEntry.Action action = QueueEntry.Action.NEW;
            if (job != null && evidence != null) action = QueueEntry.Action.RESUME;
            else if (job != null && (job.attemptId() != null || job.stagingPath() != null))
                throw new IllegalArgumentException("Missing resume evidence; manual inspection required.");
            if (entry == null) {
                requireCapacity();
                if (job == null || evidence == null) throw new IllegalArgumentException("Unknown resumable job.");
                entry = QueueEntry.submitted(id, job.request(), queue.nextSequence(), evidence.handoff());
                requireDestination(id, Path.of(entry.destination()));
                commit(null, entry.enqueue(entry.sequence(), action));
            } else {
                if (!entry.reservesDestination()) requireCapacity();
                if (entry.state() == REMOVED) throw new IllegalArgumentException("Removed membership cannot be resumed.");
                requireDestination(id, Path.of(entry.destination()));
                commit(entry, entry.enqueue(queue.nextSequence(), action));
            }
            return CommandResult.APPLIED;
        });
    }
    public ShutdownResult shutdown(Duration grace) throws IOException {
        if (notifications.deliveryThread()) throw new IllegalStateException("Use requestShutdown or async().shutdown from a progress callback; do not block delivery.");
        Objects.requireNonNull(grace);
        if (grace.isNegative() || grace.compareTo(Duration.ofDays(1)) > 0) throw new IllegalArgumentException("Invalid shutdown grace.");
        long deadline = System.nanoTime() + grace.toNanos();
        if (closed.getCount() != 0) {
            // Out-of-band stop cannot be lost behind a full user mailbox or a blocked metadata write.
            shutdownRequested.set(true);
            try { closed.await(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS); }
            catch (InterruptedException error) { Thread.currentThread().interrupt(); throw new IOException("Shutdown wait interrupted; resources remain owned.", error); }
        }
        boolean notificationComplete;
        try { notificationComplete = closed.getCount() == 0 && notifications.await(deadline); }
        catch (InterruptedException error) { Thread.currentThread().interrupt(); throw new IOException("Notification shutdown wait interrupted.", error); }
        return new ShutdownResult(closed.getCount() == 0 && closeFailure.get() == null && notificationComplete, snapshot());
    }
    @Override public void close() throws IOException {
        if (!shutdown(Duration.ofSeconds(30)).complete()) throw new IOException("Shutdown incomplete: transfer resources or notification callbacks remain, or close failed. Inspect progress and administrative state.");
    }

    private <T> T call(Operation<T> operation) throws IOException {
        if (!coordinator.isAlive() || snapshot().state() == ServiceState.CLOSED) throw new IOException("Queue service closed.");
        var reply = new CompletableFuture<T>();
        if (!commands.offer(new Command<>(operation, reply))) throw new IOException("Queue command mailbox full.");
        if (!coordinator.isAlive()) reply.completeExceptionally(new IOException("Queue closed before command execution."));
        try { return reply.get(); }
        catch (InterruptedException error) { Thread.currentThread().interrupt(); throw new IOException("Command wait interrupted; inspect snapshot before retrying.", error); }
        catch (ExecutionException error) {
            if (error.getCause() instanceof IllegalArgumentException invalid) throw invalid;
            if (error.getCause() instanceof IOException io) throw io;
            throw new IOException("Queue command failed.", error.getCause());
        }
    }
    private void loop() {
        try {
            while (!resourcesClosed.get()) {
                if (closing) { Thread.sleep(20); continue; }
                if (shutdownRequested.get()) beginShutdown();
                if (stopping) for (Running running : List.copyOf(active.values())) requestStop(running, false);
                drainTerminations();
                Throwable controlError = controlFailure.getAndSet(null); if (controlError != null) degrade("Control persistence failed; inspect retained evidence.");
                if (repository.metadataFailed() && state != ServiceState.DEGRADED) degrade("Metadata repository degraded; dispatch stopped.");
                Command<?> command = commands.poll(20, TimeUnit.MILLISECONDS); if (command != null) execute(command);
                while (state == ServiceState.RUNNING && active.size() < settings.concurrency() && !stopping && !shutdownRequested.get()) {
                    if (repository.metadataFailed()) { degrade("Metadata repository degraded; dispatch stopped."); break; }
                    if (!dispatch()) break;
                }
                if (stopping && active.isEmpty() && !closing) closeResources();
                if (!closing) publish();
            }
        } catch (Throwable error) {
            degrade("Coordinator failed; dispatch stopped (" + error.getClass().getSimpleName() + ").");
            beginShutdown();
            // Keep the writer owned until the worker really stops, including on coordinator failure.
            while (!active.isEmpty()) {
                drainTerminations();
                try { Thread.sleep(20); } catch (InterruptedException interrupted) { /* No forced release. */ }
            }
            if (!closing) closeResources();
            while (!resourcesClosed.get()) try { Thread.sleep(20); } catch (InterruptedException ignored) { }
        } finally {
            var previous = snapshot();
            published.set(new Snapshot(ServiceState.CLOSED, closeFailure.get() == null ? diagnostic : "Resource close failed; inspect retained state.", null, previous.jobs(), previous.concurrency(), List.of()));
            Command<?> pending; while ((pending = commands.poll()) != null) pending.reply().completeExceptionally(new IOException("Queue closed before command execution."));
            progressPublished.updateAndGet(previousProgress -> {
                var summary = previousProgress.queue();
                return new ProgressSnapshot(progressRevision.incrementAndGet(), new ProgressSnapshot.QueueSummary(ServiceState.CLOSED,
                        summary.waiting(), 0, summary.held(), summary.completed(), summary.failed(), summary.concurrency(), false, false, summary.degraded()), previousProgress.jobs(), notifications.failed());
            });
            asyncCommands.close();
            closed.countDown();
        }
    }
    private <T> void execute(Command<T> command) {
        try { T result = command.operation().run(); publish(true); command.reply().complete(result); }
        catch (Throwable error) { if (repository.metadataFailed()) degrade("Required metadata operation failed; admission/dispatch stopped."); publish(true); command.reply().completeExceptionally(error); }
    }
    private boolean dispatch() {
        QueueEntry waiting = queue.list().stream().filter(e -> e.state() == WAITING).findFirst().orElse(null);
        if (waiting == null) return false;
        QueueEntry claim = waiting.claim(); var running = new Running(claim, new DownloadControl());
        if (active.putIfAbsent(claim.id(), running) != null) throw new IllegalStateException("Duplicate active dispatch.");
        lastSamples.remove(claim.id()); lastErrors.remove(claim.id());
        try {
            commit(waiting, claim); faults.check(FailureInjector.Point.AFTER_QUEUE_CLAIM, claim.id());
            if (repository.metadataFailed()) throw new IOException("Repository degraded after claim; execution retained for recovery.");
            worker.execute(() -> run(running)); publish(true); return true;
        } catch (Exception error) {
            // No worker was launched. A successful claim may exist: leave it unresolved for recovery.
            active.remove(claim.id(), running); degrade("Dispatch claim/start failed; any committed claim retained."); return false;
        }
    }
    private void run(Running running) {
        PersistentDownloads.Execution result = null; Throwable failure = null;
        try {
            faults.check(FailureInjector.Point.BEFORE_QUEUE_WORKER, running.claim().id());
            QueueEntry claim = running.claim();
            result = claim.action() == QueueEntry.Action.NEW
                    ? downloads.executeQueued(claim.id(), claim.token(), claim.request(), running.control(), claim.handoff())
                    : downloads.resumeQueued(claim.id(), claim.token(), running.control());
        } catch (Throwable error) { failure = error; }
        finally {
            running.control().finished();
            try { faults.check(FailureInjector.Point.BEFORE_QUEUE_TERMINATION, running.claim().id()); }
            catch (Throwable error) { if (failure == null) failure = error; }
            deliverTermination(new Termination(running.claim().id(), running.claim().token(), result, failure));
        }
    }
    // Package-private deterministic seam: stale/duplicate events cannot displace a current worker's result.
    void deliverTermination(Termination done) {
        Running running = active.get(done.id());
        if (running != null && running.claim().token().equals(done.token())) running.termination().compareAndSet(null, done);
    }
    private void drainTerminations() {
        for (Running running : List.copyOf(active.values())) {
            Termination done = running.termination().getAndSet(null);
            if (done != null) finish(done);
        }
    }
    private void finish(Termination done) {
        Running running = active.get(done.id());
        if (running == null || !running.claim().token().equals(done.token())) return;
        QueueEntry claim = running.claim();
        TransferProgress.Sample stoppedSample = running.control().progressSample();
        if (stoppedSample != null) lastSamples.put(claim.id(), stoppedSample);
        QueueEntry.State next = RECOVERY_HOLD; String note = "Execution stopped; uncertain evidence retained for explicit recovery.";
        if (done.error() == null && done.execution() != null) {
            lastErrors.put(claim.id(), done.execution().result().error().name());
            var result = done.execution().result();
            next = switch (done.execution().job().status()) {
                case COMPLETED -> result.status() == DownloadResult.Status.COMPLETED ? FINISHED : RECOVERY_HOLD;
                case PAUSED -> HELD;
                case CANCELLED -> CANCELLED;
                case FAILED -> FINISHED;
                default -> RECOVERY_HOLD;
            };
            note = result.message();
            if (result.error() == DownloadResult.Error.PERSISTENCE) degrade("Required execution commit failed; evidence retained.");
        } else if (repository.metadataFailed()) degrade("Worker storage/commit failed; inspect recovery evidence.");
        if (repository.metadataFailed()) degrade("Metadata commit failed; new work requires recovery after shutdown.");
        try { commit(claim, claim.state(next, note)); }
        catch (IOException error) { degrade("Worker stopped but queue outcome commit failed; claim retained."); }
        active.remove(claim.id(), running); // Release only this matching actual worker's slot.
    }
    private boolean requestStop(Running running, boolean cancel) {
        AtomicBoolean sent = cancel ? running.cancelSent() : running.pauseSent();
        if (!sent.compareAndSet(false, true)) return true;
        try { controls.execute(() -> {
            try { if (cancel) running.control().cancel(); else if (!running.control().pause()) running.control().cancel(); }
            catch (Throwable error) { controlFailure.compareAndSet(null, error); running.control().cancel(); }
        }); return true; }
        catch (RejectedExecutionException full) { sent.set(false); return false; }
    }
    private void beginShutdown() {
        if (stopping) return;
        stopping = true; if (state != ServiceState.DEGRADED) state = ServiceState.STOPPING;
        for (Running running : List.copyOf(active.values())) requestStop(running, false);
    }
    private void closeResources() {
        closing = true; worker.shutdown(); publish(true); notifications.close();
        controls.execute(() -> {
            try {
                while (!worker.awaitTermination(1, TimeUnit.SECONDS)) { /* Actual task/executor termination, never Future cancellation. */ }
                downloads.close();
            } catch (Throwable error) { closeFailure.set(error); }
            finally { controls.shutdown(); resourcesClosed.set(true); }
        });
    }
    private void recoverQueue() throws IOException {
        Set<String> destinations = new HashSet<>();
        for (QueueEntry entry : queue.list()) {
            DownloadJob job = findJob(entry.id());
            if (job != null && (!job.source().equals(entry.source()) || !job.destination().equals(entry.destination())
                    || !Objects.equals(job.expectedSha256(), entry.expectedSha256()) || job.timeoutNanos() != entry.timeoutNanos()
                    || job.maxRedirects() != entry.maxRedirects())) throw new IOException("Queue/job request identity differs; no dispatch authorized.");
            var evidence = downloads.resumeEvidence(entry.id());
            if (evidence != null && evidence.handoff() != entry.handoff()) throw new IOException("Queue ownership preference differs from saved resume evidence.");
            if (entry.state() == CLAIMED || entry.state() == WAITING && job != null && job.status() != JobStatus.PAUSED
                    || entry.state() == HELD && job != null && job.status() == JobStatus.COMPLETED) {
                boolean completed = job != null && downloads.completionConfirmed(job.id());
                queue.save(entry, entry.state(completed ? FINISHED : RECOVERY_HOLD, completed ? "Recovered completed transaction; not redispatched." : "Interrupted claim; explicit recovery required."));
            }
            QueueEntry current = queue.get(entry.id());
            if (current.reservesDestination() && !destinations.add(destinationKey(Path.of(current.destination())))) throw new IOException("Conflicting durable destination reservations.");
        }
    }
    private void commit(QueueEntry previous, QueueEntry next) throws IOException {
        try {
            synchronized (repository) {
                if ((next.state() == WAITING || next.state() == CLAIMED) && repository.metadataFailed())
                    throw new IOException("Repository degraded; no new durable admission/dispatch authorized.");
                queue.save(previous, next);
            }
        }
        catch (IOException error) { repository.recordMetadataFailure(error); degrade("Queue commit failed; prior state/claims retained."); throw error; }
    }
    private void requireCapacity() {
        var entries = queue.list();
        if (entries.size() >= 10000 || entries.stream().filter(QueueEntry::reservesDestination).count() >= 1000)
            throw new IllegalArgumentException("Queue capacity reached (1,000 live memberships; 10,000 history entries).");
    }
    private void requireHealthy() {
        if (repository.metadataFailed()) degrade("Metadata repository degraded; no admission authorized.");
        if (stopping || shutdownRequested.get() || state == ServiceState.DEGRADED) throw new IllegalArgumentException("Queue is stopping or degraded; no admission/dispatch authorized.");
    }
    private void requireDestination(String id, Path destination) {
        String key = destinationKey(destination);
        if (Files.exists(destination, LinkOption.NOFOLLOW_LINKS)) throw new IllegalArgumentException("Destination already exists.");
        if (queue.list().stream().anyMatch(entry -> !entry.id().equals(id) && entry.reservesDestination() && destinationKey(Path.of(entry.destination())).equals(key)))
            throw new IllegalArgumentException("Destination already reserved by another queued job.");
    }
    private static String destinationKey(Path path) { return path.toAbsolutePath().normalize().toString().toUpperCase(Locale.ROOT); }
    private boolean isActive(String id) { return active.containsKey(id); }
    private DownloadJob findJob(String id) { return downloads.history().stream().filter(job -> job.id().equals(id)).findFirst().orElse(null); }
    private void degrade(String reason) { state = ServiceState.DEGRADED; diagnostic = reason; }
    private void publish() { publish(false); }
    private void publish(boolean force) {
        long now = System.nanoTime();
        if (!force && published.get() != null && now - lastPublication < SpeedSampler.INTERVAL_NANOS) return;
        lastPublication = now;
        synchronized (repository) {
            Map<String, DownloadJob> history = new LinkedHashMap<>(); for (var job : downloads.history()) history.put(job.id(), job);
            List<JobSnapshot> views = new ArrayList<>(); int position = 0;
            for (var entry : queue.list()) {
                var evidence = downloads.resumeEvidence(entry.id());
                views.add(new JobSnapshot(entry.id(), entry, history.remove(entry.id()), entry.state() == WAITING ? ++position : 0, evidence == null ? 0 : evidence.confirmedBytes()));
            }
            for (var job : history.values()) { var evidence = downloads.resumeEvidence(job.id()); views.add(new JobSnapshot(job.id(), null, job, 0, evidence == null ? 0 : evidence.confirmedBytes())); }
            List<String> activeIds = queue.list().stream().map(QueueEntry::id).filter(active::containsKey).toList();
            published.set(new Snapshot(state, diagnostic, activeIds.isEmpty() ? null : activeIds.getFirst(), views, settings.concurrency(), activeIds));
            publishProgress(views);
        }
        lastPublication = System.nanoTime();
    }
    /** Metadata-only projection under the repository monitor; no controls, callbacks or filesystem work. */
    private void publishProgress(List<JobSnapshot> views) {
        List<ProgressSnapshot.JobProgress> jobs = new ArrayList<>();
        int waiting = 0, held = 0, completedCount = 0, failedCount = 0;
        boolean healthy = !stopping && !shutdownRequested.get() && state != ServiceState.DEGRADED && !repository.metadataFailed();
        for (JobSnapshot view : views) {
            DownloadJob job = view.transfer(); QueueEntry entry = view.entry();
            Running running = active.get(view.id());
            var evidence = downloads.resumeEvidence(view.id());
            if (evidence != null && (job == null || !evidence.matches(job))) evidence = null;
            TransferProgress.Sample sample = running == null ? lastSamples.get(view.id()) : running.control().progressSample();
            boolean completed = job != null && downloads.completionConfirmed(job.id());
            ProgressSnapshot.State lifecycle;
            if (completed) lifecycle = ProgressSnapshot.State.COMPLETED;
            else if (entry != null && entry.state() == WAITING) lifecycle = ProgressSnapshot.State.WAITING;
            else if (entry != null && entry.state() == REMOVED) lifecycle = ProgressSnapshot.State.REMOVED;
            else if (entry != null && entry.state() == RECOVERY_HOLD) lifecycle = ProgressSnapshot.State.RECOVERY_HOLD;
            else if (entry != null && entry.state() == HELD) lifecycle = job != null && job.status() == JobStatus.PAUSED ? ProgressSnapshot.State.PAUSED : ProgressSnapshot.State.HELD;
            else if (entry != null && entry.state() == CANCELLED) lifecycle = ProgressSnapshot.State.CANCELLED;
            else if (job != null && job.status() == JobStatus.COMPLETED) lifecycle = ProgressSnapshot.State.PUBLISHING;
            else if (job == null || job.status() == JobStatus.CREATED || running != null && sample == null && job.status() == JobStatus.DOWNLOADING) lifecycle = ProgressSnapshot.State.PREPARING;
            else lifecycle = ProgressSnapshot.State.valueOf(job.status().name());
            long durable = evidence == null ? job != null && job.verifiedBytes() != null ? job.verifiedBytes() : 0 : evidence.confirmedBytes();
            long received = sample == null ? durable : Math.max(0, sample.receivedBytes());
            long restored = sample == null ? durable : sample.restoredBytes();
            Long total = sample != null ? sample.totalBytes() : evidence != null && evidence.remote() != null ? evidence.remote().totalLength() : null;
            if (completed && job.verifiedBytes() != null) { received = job.verifiedBytes(); durable = job.verifiedBytes(); total = job.verifiedBytes(); }
            double speed = running == null ? 0 : running.speed().sample(sample, System.nanoTime(), lifecycle == ProgressSnapshot.State.DOWNLOADING);
            boolean removable = entry != null && running == null && entry.state() != CLAIMED;
            boolean supportedResume = !completed && running == null && (entry != null && entry.state() != REMOVED
                    && entry.state() != CLAIMED && (job == null || job.attemptId() == null)
                    || evidence != null && job != null && Set.of(JobStatus.PAUSED, JobStatus.FAILED, JobStatus.CANCELLED, JobStatus.INTERRUPTED).contains(job.status())
                    && (entry == null || entry.state() != REMOVED));
            boolean retry = supportedResume && job != null && Set.of(JobStatus.FAILED, JobStatus.CANCELLED, JobStatus.INTERRUPTED).contains(job.status());
            if (entry != null && entry.state() == WAITING) supportedResume = false;
            boolean pausable = healthy && (entry != null && entry.state() == WAITING || running != null && sample != null
                    && lifecycle == ProgressSnapshot.State.DOWNLOADING);
            boolean cancellable = healthy && !completed && (running != null && Set.of(ProgressSnapshot.State.PREPARING, ProgressSnapshot.State.DOWNLOADING,
                    ProgressSnapshot.State.PAUSE_REQUESTED, ProgressSnapshot.State.RESUME_REQUESTED).contains(lifecycle)
                    || entry != null && Set.of(WAITING, HELD, RECOVERY_HOLD).contains(entry.state()));
            String information = switch (lifecycle) {
                case COMPLETED -> "Verified transaction completed.";
                case FAILED -> "Download failed; retained evidence is available for inspection.";
                case CONFLICT, RECOVERY_HOLD -> "Explicit recovery or inspection required; evidence retained.";
                case PAUSED -> "Writes stopped and pause checkpoint committed.";
                case PAUSE_REQUESTED -> "Pause requested; termination not yet confirmed.";
                default -> lifecycle.name();
            };
            String failure = lifecycle == ProgressSnapshot.State.FAILED ? lastErrors.getOrDefault(view.id(), "FAILED")
                    : lifecycle == ProgressSnapshot.State.CONFLICT || lifecycle == ProgressSnapshot.State.RECOVERY_HOLD ? "RECOVERY_REQUIRED" : null;
            String filename = Path.of(entry == null ? job.destination() : entry.destination()).getFileName().toString();
            jobs.add(new ProgressSnapshot.JobProgress(view.id(), filename, lifecycle, view.position(), entry == null ? 0 : entry.generation(), sample == null ? 0 : sample.segment(),
                    received, durable, restored, sample == null ? 0 : Math.max(0, received - restored), total,
                    SpeedSampler.percentage(received, total, completed), speed, SpeedSampler.eta(received, total, speed, lifecycle == ProgressSnapshot.State.DOWNLOADING), completed, failure, information,
                    new ProgressSnapshot.Actions(pausable, healthy && supportedResume, healthy && retry, cancellable, healthy && removable)));
            if (entry != null && entry.state() == WAITING) waiting++;
            if (Set.of(ProgressSnapshot.State.HELD, ProgressSnapshot.State.PAUSED, ProgressSnapshot.State.RECOVERY_HOLD).contains(lifecycle)) held++;
            if (completed) completedCount++;
            if (lifecycle == ProgressSnapshot.State.FAILED || lifecycle == ProgressSnapshot.State.CONFLICT) failedCount++;
        }
        var summary = new ProgressSnapshot.QueueSummary(state, waiting, active.size(), held, completedCount, failedCount, settings.concurrency(),
                state == ServiceState.RUNNING && !stopping, stopping, state == ServiceState.DEGRADED || repository.metadataFailed());
        boolean observationFailed = notifications != null && notifications.failed();
        progressPublished.updateAndGet(previous -> previous != null && previous.jobs().equals(jobs) && previous.queue().equals(summary)
                && previous.observabilityDegraded() == observationFailed ? previous
                : new ProgressSnapshot(progressRevision.incrementAndGet(), summary, jobs, observationFailed));
    }
}
