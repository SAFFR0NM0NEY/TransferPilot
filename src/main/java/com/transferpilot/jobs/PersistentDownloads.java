package com.transferpilot.jobs;

import com.transferpilot.download.*;
import com.transferpilot.filesystem.*;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import static com.transferpilot.jobs.JobStatus.*;

/** Sequential local application service. All required checkpoints precede their in-memory commit. */
public final class PersistentDownloads implements AutoCloseable {
    private final JobStore store;
    private final DownloadEngine engine;
    private final FailureInjector faults;
    private final HandoffJournal handoffs;
    private final WindowsWitnessCleanup nativeCleanup;
    private final ResumeJournal resumes;
    private final ResumableDownloads resumable;
    private final List<String> recoveryNotes = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final java.util.concurrent.locks.ReentrantReadWriteLock executionGate = new java.util.concurrent.locks.ReentrantReadWriteLock(true);
    private final java.util.concurrent.ConcurrentHashMap<String, String> executingJobs = new java.util.concurrent.ConcurrentHashMap<>();
    private boolean closed;

    public record Execution(DownloadJob job, DownloadResult result) { }

    public PersistentDownloads(Path directory) throws IOException { this(directory, FailureInjector.NONE); }

    public PersistentDownloads(Path directory, FailureInjector faults) throws IOException {
        this.faults = Objects.requireNonNull(faults);
        store = new JobStore(directory, faults);
        engine = new DownloadEngine();
        nativeCleanup = new WindowsWitnessCleanup((boundary, path) -> faults.check(
                boundary == WindowsWitnessCleanup.Boundary.VALIDATED ? FailureInjector.Point.BEFORE_EVIDENCE_RELEASE
                        : FailureInjector.Point.AFTER_EVIDENCE_DISPOSITION));
        ResumableDownloads opened = null;
        try {
            handoffs = new HandoffJournal(store.directory(), faults, store);
            resumes = new ResumeJournal(store.directory(), faults, store);
            resumable = new ResumableDownloads(store, handoffs, resumes, nativeCleanup, faults, this::cleanupHandoff, recoveryNotes);
            opened = resumable;
            recover();
        }
        catch (Exception error) {
            if (opened != null) opened.close();
            engine.close(); store.close();
            throw error;
        }
    }

    // Queue integration uses the same lifetime writer and metadata monitor, not a second store.
    JobStore repository() { return store; }
    ResumeJournal.Entry resumeEvidence(String id) { return resumes.get(id); }
    boolean completionConfirmed(String id) {
        DownloadJob job = store.get(id);
        return job.status() == COMPLETED && (handoffs.get(id) == null || isHandedOff(job));
    }
    Execution executeQueued(String id, String token, DownloadRequest request, DownloadControl control, boolean handoff) throws IOException {
        return queued(id, token, () -> resumable.start(id, request, control, handoff));
    }
    Execution resumeQueued(String id, String token, DownloadControl control) throws IOException {
        return queued(id, token, () -> resumable.resume(id, control));
    }
    @FunctionalInterface private interface Work<T> { T run() throws IOException; }
    private <T> T queued(String id, String token, Work<T> work) throws IOException {
        executionGate.readLock().lock();
        try {
            if (closed) throw new IOException("Download service closed.");
            if (executingJobs.putIfAbsent(id, token) != null) throw new IOException("Duplicate job execution rejected.");
            try { return work.run(); } finally { executingJobs.remove(id, token); }
        } finally { executionGate.readLock().unlock(); }
    }
    private <T> T exclusive(Work<T> work) throws IOException {
        executionGate.writeLock().lock();
        try { if (closed) throw new IOException("Download service closed."); return work.run(); }
        finally { executionGate.writeLock().unlock(); }
    }
    public List<DownloadJob> history() { return store.list(); }
    public DownloadJob status(String id) { return store.get(id); }
    public synchronized List<String> recoveryNotes() { return List.copyOf(recoveryNotes); }

    public synchronized Execution startResumable(DownloadRequest request, DownloadControl control, boolean handoff) throws IOException {
        return exclusive(() -> resumable.start(request, control, handoff));
    }
    public synchronized Execution resume(String id, DownloadControl control) throws IOException {
        return exclusive(() -> resumable.resume(id, control));
    }

    public synchronized Execution download(DownloadRequest request, CancellationToken token) throws IOException {
        return exclusive(() -> create(request, token, false));
    }

    /** Explicit new contract; never silently reinterprets legacy history. */
    public synchronized Execution downloadWithHandoff(DownloadRequest request, CancellationToken token) throws IOException {
        return exclusive(() -> create(request, token, true));
    }

    private Execution create(DownloadRequest request, CancellationToken token, boolean handoff) throws IOException {
        // Canonical parent prevents a later recovery from silently following a different parent alias.
        Path canonical = request.destination().getParent().toRealPath().resolve(request.destination().getFileName());
        var canonicalRequest = new DownloadRequest(request.source(), canonical, request.expectedSha256(), request.timeout(), request.maxRedirects());
        DownloadJob job = DownloadJob.create(canonicalRequest);
        store.saveChecked(null, job);
        return execute(job, token, handoff);
    }

    public synchronized Execution retry(String id, CancellationToken token) throws IOException {
        return exclusive(() -> {
            DownloadJob job = store.get(id);
            if (resumes.get(id) != null) throw new IllegalArgumentException("Use resume for a resumable job; legacy retry does not manage its checkpoint.");
            if (handoffs.get(id) != null) throw new IllegalArgumentException("Handoff-attempt evidence is retained for inspection; automatic retry is not enabled.");
            if (job.status() != INTERRUPTED && job.status() != FAILED && job.status() != CANCELLED)
                throw new IllegalArgumentException("Only interrupted, failed or cancelled jobs can be retried.");
            // If cleanup cannot prove ownership, do not throw away the only recorded identity.
            FileEvidence.removeOwnedStaging(job);
            return execute(job, token, false);

        });
    }

    private Execution execute(DownloadJob job, CancellationToken token, boolean handoff) throws IOException {
        String id = job.id();
        store.saveChecked(job, job.begin());
        if (handoff) handoffs.save(new HandoffJournal.Entry(id, store.get(id).attemptId(), null, null, null, HandoffJournal.Phase.PLANNED));
        DownloadResult result = engine.download(store.get(id).request(), token, new DownloadLifecycle() {
            @Override public void stagingCreated(Path staging) throws IOException {
                checkpoint(() -> {
                    DownloadJob previous = store.get(id);
                    String witness = FileEvidence.createOwnershipLink(staging);
                    store.saveChecked(previous, previous.staged(staging, witness));
                    if (handoff) {
                        WindowsFileIdentity identity = nativeCleanup.capture(staging);
                        if (!identity.equals(nativeCleanup.capture(Path.of(store.get(id).ownershipPath()))))
                            throw new IOException("Ownership link identity differs.");
                        handoffs.save(new HandoffJournal.Entry(id, store.get(id).attemptId(), staging.toString(),
                                store.get(id).ownershipPath(), identity, HandoffJournal.Phase.READY));
                    }
                    faults.check(FailureInjector.Point.AFTER_STAGING_CHECKPOINT);
                });
            }
            @Override public void prepared(Path destination, Path staging, long bytes, String hash) throws IOException {
                checkpoint(() -> {
                    DownloadJob current = store.get(id);
                    if (!FileEvidence.owned(staging, current)) throw new IOException("Staging identity changed before publication.");
                    store.saveChecked(current, current.prepared(bytes, hash));
                    faults.check(FailureInjector.Point.AFTER_PREPARED_CHECKPOINT);
                });
            }
            @Override public void published(Path destination) throws IOException {
                checkpoint(() -> {
                    faults.check(FailureInjector.Point.AFTER_LINK_BEFORE_COMPLETION);
                    if (handoff && (!FileEvidence.verified(destination, store.get(id))
                            || !handoffs.get(id).identity().equals(nativeCleanup.capture(destination))))
                        throw new IOException("Publication evidence changed before completion; retained for inspection.");
                    store.transition(id, COMPLETED, null);
                    if (handoff) {
                        handoffs.save(handoffs.get(id).phase(HandoffJournal.Phase.HANDED_OFF));
                        faults.check(FailureInjector.Point.AFTER_HANDOFF_COMMIT);
                    }
                    faults.check(FailureInjector.Point.AFTER_COMPLETION_BEFORE_CLEANUP);
                });
            }
            @Override public boolean managesEvidence() { return handoff; }
        });
        DownloadJob current = store.get(id);
        if (current.status() == DOWNLOADING) {
            JobStatus terminal = result.status() == DownloadResult.Status.CANCELLED ? CANCELLED : FAILED;
            store.saveChecked(current, current.transition(terminal, "Transfer stopped (" + result.error() + ")."));
            try { if (!handoff) FileEvidence.removeOwnedStaging(store.get(id)); }
            catch (IOException error) {
                result = new DownloadResult(result.status(), result.destination(), result.bytes(), result.sha256(),
                        result.error(), result.message() + " Managed staging cleanup deferred to recovery.");
            }
        }
        // A PUBLISHING checkpoint is left intact on failure: startup must reconcile its evidence.
        // Never overwrite it with FAILED just because the final completion commit failed.
        current = store.get(id);
        if (current.status() == COMPLETED && (!handoff || isHandedOff(current)) && result.status() != DownloadResult.Status.COMPLETED)
            result = new DownloadResult(DownloadResult.Status.COMPLETED, Path.of(current.destination()),
                    current.verifiedBytes(), current.verifiedSha256(), DownloadResult.Error.NONE,
                    "Download completed; post-commit cleanup was deferred to recovery.");
        if (handoff && isHandedOff(current)) {
            cleanupHandoff(current);
            if (handoffs.get(id).phase() != HandoffJournal.Phase.RELEASED)
                result = new DownloadResult(result.status(), result.destination(), result.bytes(), result.sha256(), result.error(),
                        result.message() + " Evidence release deferred; inspect retained-evidence diagnostics.");
        } else if (handoff) {
            result = new DownloadResult(result.status(), result.destination(), result.bytes(), result.sha256(), result.error(),
                    result.message() + " Any recorded transaction evidence is retained for inspection.");
        }
        return new Execution(current, result);
    }

    @FunctionalInterface private interface Checkpoint { void run() throws IOException; }
    private static void checkpoint(Checkpoint operation) throws DownloadLifecycle.CheckpointException {
        try { operation.run(); }
        catch (IOException error) { throw new DownloadLifecycle.CheckpointException(error); }
    }

    public synchronized void recover() throws IOException {
        exclusive(() -> {
            recoveryNotes.clear();
            for (Path remnant : store.checkpointRemnants())
                recoveryNotes.add("Uncommitted state temporary preserved: " + remnant);
            try (var remnants = Files.newDirectoryStream(store.directory(), "handoffs-*.tmp")) {
                for (Path remnant : remnants) recoveryNotes.add("Uncommitted handoff temporary preserved: " + remnant);
            }
            Set<String> knownJobs = new HashSet<>();
            for (DownloadJob job : store.list()) knownJobs.add(job.id());
            for (HandoffJournal.Entry entry : handoffs.entries())
                if (!knownJobs.contains(entry.jobId())) recoveryNotes.add("Unrecognized handoff job " + entry.jobId() + ": no cleanup authorized.");
            for (DownloadJob job : store.list()) {
                if (resumable.recover(job)) continue;
                HandoffJournal.Entry entry = handoffs.get(job.id());
                if (entry != null && !entry.matches(job)) throw new IOException("Handoff journal does not match its recorded job; no cleanup performed.");
                if (isHandedOff(job)) { cleanupHandoff(job); continue; }
                DownloadJob next;
                try { next = reconcile(job); }
                catch (IOException error) {
                    // Inaccessible evidence is not proof of loss. Keep the checkpoint for the next startup.
                    recoveryNotes.add("Job " + job.id() + ": evidence could not be inspected; checkpoint preserved.");
                    continue;
                }
                if (entry != null && next != job && next.status() == INTERRUPTED)
                    next = next.transition(INTERRUPTED, "Interrupted handoff attempt; evidence retained for inspection. Automatic retry is disabled.");
                if (next != job) store.saveChecked(job, next); // Commit failure propagates: never report a successful recovery.
                if (entry != null && next.status() == COMPLETED && entry.phase() == HandoffJournal.Phase.READY) {
                    boolean identityMatches;
                    try {
                        identityMatches = entry.identity().equals(nativeCleanup.capture(Path.of(next.stagingPath())))
                                && entry.identity().equals(nativeCleanup.capture(Path.of(next.ownershipPath())));
                    } catch (IOException | UnsupportedOperationException error) {
                        recoveryNotes.add("Job " + next.id() + ": native handoff identity could not be established; all evidence retained.");
                        continue;
                    }
                    if (!identityMatches) {
                        store.saveChecked(next, next.transition(CONFLICT, "Native transaction identity differs; evidence retained."));
                        continue;
                    }
                    handoffs.save(entry.phase(HandoffJournal.Phase.HANDED_OFF));
                    cleanupHandoff(next);
                } else if (entry == null && next.status() != PUBLISHING && next.status() != CONFLICT) {
                    var resumableEntry = resumes.get(next.id());
                    if (resumableEntry != null) {
                        if (next.status() == COMPLETED && resumableEntry.matches(next)) {
                            var release = nativeCleanup.release(Path.of(resumableEntry.stagingPath()), resumableEntry.identity());
                            if (release.outcome() != WindowsWitnessCleanup.Outcome.RELEASED && release.outcome() != WindowsWitnessCleanup.Outcome.ABSENT)
                                recoveryNotes.add("Job " + next.id() + ": staging cleanup deferred; recorded witness preserved.");
                        }
                        continue;
                    }
                    try { FileEvidence.removeOwnedStaging(next); }
                    catch (IOException error) { recoveryNotes.add("Job " + next.id() + ": staging cleanup deferred; file preserved."); }
                }
            }
            reportOrphans();

                return null;
        });
    }

    private boolean isHandedOff(DownloadJob job) {
        HandoffJournal.Entry entry = handoffs.get(job.id());
        return job.status() == COMPLETED && entry != null && entry.matches(job)
                && (entry.phase() == HandoffJournal.Phase.HANDED_OFF || entry.phase() == HandoffJournal.Phase.RELEASED);
    }

    private void cleanupHandoff(DownloadJob job) {
        HandoffJournal.Entry entry = handoffs.get(job.id());
        if (!isHandedOff(job) || entry.phase() == HandoffJournal.Phase.RELEASED) return;
        boolean released = true;
        for (String path : List.of(entry.stagingPath(), entry.ownershipPath())) {
            var result = nativeCleanup.release(Path.of(path), entry.identity());
            if (result.outcome() != WindowsWitnessCleanup.Outcome.RELEASED && result.outcome() != WindowsWitnessCleanup.Outcome.ABSENT) {
                released = false;
                recoveryNotes.add("Job " + job.id() + ": " + result.outcome() + " " + path + "; " + result.diagnostic());
            }
        }
        if (released) {
            try { handoffs.save(entry.phase(HandoffJournal.Phase.RELEASED)); }
            catch (IOException error) { recoveryNotes.add("Job " + job.id() + ": cleanup bookkeeping deferred; completion remains committed."); }
        }
    }

    public record RetainedStorage(long knownLogicalBytes, int knownFileObjects, int uncertainEntries) { }
    /** Read-only logical-content accounting, deduplicating hard links; never an allocated-block claim. */
    public synchronized RetainedStorage retainedStorage() {
        Set<WindowsFileIdentity> counted = new HashSet<>(); long bytes = 0; int uncertain = 0;
        Set<Path> recorded = new HashSet<>(), parents = new HashSet<>();
        for (DownloadJob job : store.list()) {
            parents.add(Path.of(job.destination()).getParent());
            if (job.ownershipPath() == null) continue;
            for (String name : List.of(job.stagingPath(), job.ownershipPath())) {
                Path path = Path.of(name);
                recorded.add(path);
                if (!Files.exists(path, LinkOption.NOFOLLOW_LINKS)) continue;
                try {
                    var entry = handoffs.get(job.id());
                    var resume = resumes.get(job.id());
                    var inspected = nativeCleanup.inspect(path);
                    boolean owned = entry != null && entry.identity() != null ? entry.identity().equals(inspected.identity())
                            : resume != null && resume.matches(job) ? resume.identity().equals(inspected.identity())
                            : FileEvidence.owned(path, job) && inspected.identity().equals(nativeCleanup.capture(Path.of(job.destination())));
                    if (!owned) { uncertain++; continue; }
                    if (counted.add(inspected.identity())) bytes = Math.addExact(bytes, inspected.logicalBytes());
                } catch (IOException | UnsupportedOperationException error) { uncertain++; }
            }
        }
        for (Path parent : parents) try (var paths = Files.newDirectoryStream(parent, ".transferpilot-*")) {
            for (Path path : paths) if (!recorded.contains(path)) uncertain++;
        } catch (IOException error) { /* Directory-wide uncertainty is already reported by recovery. */ }
        return new RetainedStorage(bytes, counted.size(), uncertain);
    }

    private DownloadJob reconcile(DownloadJob job) throws IOException {
        Path destination = Path.of(job.destination());
        Path parent = destination.getParent();
        if (!parent.toRealPath().equals(parent)) throw new IOException("Destination parent changed.");
        boolean finalExists = Files.exists(destination, LinkOption.NOFOLLOW_LINKS);
        if (job.status() == COMPLETED) {
            return finalExists && FileEvidence.verified(destination, job) ? job
                    : job.transition(CONFLICT, "Recorded completed file is missing or its identity/content changed; no file modified.");
        }
        if (job.status() == PUBLISHING) {
            Path staging = Path.of(job.stagingPath());
            if (finalExists) {
                if (FileEvidence.verified(staging, job) && FileEvidence.verified(destination, job)
                        && Files.isSameFile(staging, destination))
                    return job.transition(COMPLETED, "Recovered verified hard-link publication.");
                return job.transition(CONFLICT, "Destination or publication evidence conflicts; all files preserved.");
            }
            if (Files.exists(staging, LinkOption.NOFOLLOW_LINKS) && !FileEvidence.verified(staging, job))
                return job.transition(CONFLICT, "Prepared staging evidence changed; file preserved.");
            return job.transition(INTERRUPTED, "Interrupted before publication; retry starts from byte zero.");
        }
        if (job.status() == CREATED || job.status() == DOWNLOADING) {
            if (finalExists) return job.transition(CONFLICT, "Destination exists without a publication checkpoint; file preserved.");
            if (job.stagingPath() != null && Files.exists(Path.of(job.stagingPath()), LinkOption.NOFOLLOW_LINKS)
                    && !FileEvidence.owned(Path.of(job.stagingPath()), job))
                return job.transition(CONFLICT, "Staging identity changed; file preserved.");
            return job.transition(INTERRUPTED, "Application stopped before completion; retry starts from byte zero.");
        }
        return job;
    }

    private void reportOrphans() throws IOException {
        Set<Path> recorded = new HashSet<>();
        Set<Path> parents = new HashSet<>();
        for (DownloadJob job : store.list()) {
            parents.add(Path.of(job.destination()).getParent());
            if (job.stagingPath() != null) recorded.add(Path.of(job.stagingPath()));
            if (job.ownershipPath() != null) recorded.add(Path.of(job.ownershipPath()));
        }
        for (Path parent : parents) {
            try (var paths = Files.newDirectoryStream(parent, ".transferpilot-*")) {
                for (Path path : paths) if (!recorded.contains(path))
                    recoveryNotes.add("Unrecorded staging-like file preserved (ownership unknown): " + path);
            } catch (IOException error) { recoveryNotes.add("Could not inspect staging directory: " + parent); }
        }
    }

    @Override public synchronized void close() throws IOException {
        executionGate.writeLock().lock();
        try {
            if (closed) return;
            closed = true;
            try { resumable.close(); } finally { try { engine.close(); } finally { store.close(); } }
        } finally { executionGate.writeLock().unlock(); }
    }
}
