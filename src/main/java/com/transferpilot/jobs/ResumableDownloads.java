package com.transferpilot.jobs;

import com.transferpilot.download.*;
import com.transferpilot.filesystem.*;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.function.Consumer;
import static com.transferpilot.jobs.JobStatus.*;

/** Sequential application workflow for explicitly resumable jobs; legacy workflows remain unchanged. */
final class ResumableDownloads implements AutoCloseable {
    private final JobStore store;
    private final HandoffJournal handoffs;
    private final ResumeJournal resumes;
    private final WindowsWitnessCleanup filesystem;
    private final FailureInjector faults;
    private final Consumer<DownloadJob> handoffCleanup;
    private final List<String> notes;
    private final ResumableTransfer transfer = new ResumableTransfer();

    ResumableDownloads(JobStore store, HandoffJournal handoffs, ResumeJournal resumes, WindowsWitnessCleanup filesystem,
                      FailureInjector faults, Consumer<DownloadJob> handoffCleanup, List<String> notes) {
        this.store = store; this.handoffs = handoffs; this.resumes = resumes; this.filesystem = filesystem;
        this.faults = faults; this.handoffCleanup = handoffCleanup; this.notes = notes;
    }
    PersistentDownloads.Execution start(DownloadRequest request, DownloadControl control, boolean handoff) throws IOException {
        return start(UUID.randomUUID().toString(), request, control, handoff, false);
    }
    PersistentDownloads.Execution start(String id, DownloadRequest request, DownloadControl control, boolean handoff) throws IOException {
        return start(id, request, control, handoff, true);
    }
    private PersistentDownloads.Execution start(String id, DownloadRequest request, DownloadControl control, boolean handoff, boolean stableDestination) throws IOException {
        if (request.destination().getFileSystem() != FileSystems.getDefault())
            throw new IOException("Resumable storage requires the supported default Windows filesystem; no provider conversion is permitted.");
        Path destination = request.destination().getParent().toRealPath().resolve(request.destination().getFileName());
        if (stableDestination && !destination.equals(request.destination()))
            throw new IOException("Recorded destination parent changed; no new staging/publication authorized.");
        var job = DownloadJob.create(id, new DownloadRequest(request.source(), destination, request.expectedSha256(), request.timeout(), request.maxRedirects()));
        DownloadJob existing = store.list().stream().filter(saved -> saved.id().equals(id)).findFirst().orElse(null);
        if (existing == null) { store.saveChecked(null, job); if (stableDestination) faults.check(FailureInjector.Point.AFTER_QUEUE_JOB_CREATED); }
        else {
            if (existing.status() != INTERRUPTED || existing.attemptId() != null || existing.stagingPath() != null
                    || !existing.request().equals(job.request())) throw new IOException("Existing job cannot be started as new; recovery evidence retained.");
            job = existing;
        }
        return execute(fresh(job, handoff, null), control);
    }
    PersistentDownloads.Execution resume(String id, DownloadControl control) throws IOException {
        DownloadJob job = store.get(id); ResumeJournal.Entry entry = resumes.get(id);
        if (entry == null) throw new IllegalArgumentException("This legacy job has no resumable checkpoint; use its existing retry workflow.");
        if (!Set.of(PAUSED, INTERRUPTED, FAILED, CANCELLED).contains(job.status())) throw new IllegalArgumentException("Job is not eligible for resume.");
        store.saveChecked(job, job.transition(RESUME_REQUESTED, "Explicit resume requested."));
        String invalid = validate(entry, store.get(id));
        if (invalid != null) entry = fresh(store.get(id), entry.handoff(), "Restarted from zero: " + invalid + "; old evidence preserved.");
        else {
            // Only the validated prefix is trusted after a crash. Discard an uncommitted tail, never an unrelated file.
            try (var guard = filesystem.guard(Path.of(entry.stagingPath()), entry.identity());
                 var file = FileChannel.open(Path.of(entry.stagingPath()), StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
                 var lock = file.lock()) { file.truncate(entry.confirmedBytes()); file.force(true); }
            catch (Exception error) {
                store.transition(id, FAILED, "Could not prepare validated partial; files retained.");
                throw new IOException("Could not prepare validated partial; files retained.", error);
            }
            store.transition(id, DOWNLOADING, entry.reason());
        }
        return execute(entry, control);
    }

    private ResumeJournal.Entry fresh(DownloadJob job, boolean handoff, String reason) throws IOException {
        job = store.saveChecked(job, job.begin());
        if (handoff) handoffs.save(new HandoffJournal.Entry(job.id(), job.attemptId(), null, null, null, HandoffJournal.Phase.PLANNED));
        try {
            Path stage = Files.createTempFile(Path.of(job.destination()).getParent(), ".transferpilot-", ".part");
            String owner = FileEvidence.createOwnershipLink(stage);
            job = store.saveChecked(job, job.staged(stage, owner));
            var identity = filesystem.capture(stage);
            if (!identity.equals(filesystem.capture(Path.of(owner)))) throw new IOException("Partial ownership differs.");
            if (handoff) handoffs.save(new HandoffJournal.Entry(job.id(), job.attemptId(), stage.toString(), owner, identity, HandoffJournal.Phase.READY));
            var entry = new ResumeJournal.Entry(job.id(), job.attemptId(), stage.toString(), owner, identity, 0,
                    ResumableTransfer.hash(ResumableTransfer.sha256()), null, handoff, reason);
            resumes.save(entry); return entry;
        } catch (IOException | UnsupportedOperationException error) {
            store.transition(job.id(), FAILED, "Resume storage/checkpoint unavailable; evidence retained.");
            throw new IOException("Resumable operation requires validated Windows/local NTFS storage and writable checkpoints.", error);
        }
    }

    private PersistentDownloads.Execution execute(ResumeJournal.Entry seed, DownloadControl control) throws IOException {
        String id = seed.jobId(); Path stage = Path.of(seed.stagingPath());
        control.bind(id, () -> {
            DownloadJob current = store.get(id);
            if (current.status() != DOWNLOADING && current.status() != VERIFYING) throw new IOException("Job has crossed its pause boundary.");
            store.saveChecked(current, current.transition(PAUSE_REQUESTED, "Pause requested; transfer has not yet confirmed stopping."));
        });
        ResumableTransfer.Outcome outcome;
        try (var guard = filesystem.guard(stage, seed.identity())) {
            if (Files.exists(Path.of(store.get(id).destination()), LinkOption.NOFOLLOW_LINKS))
                throw new FileAlreadyExistsException(store.get(id).destination());
            outcome = transfer.transfer(store.get(id).request(), stage, seed.confirmedBytes(), seed.remote(), seed.reason(), control,
                    (bytes, hash, remote, reason) -> {
                        try { resumes.save(seed.progress(bytes, hash, remote, reason)); }
                        catch (IOException error) { throw new ResumableTransfer.PersistenceFailure(error); }
                    });
        } catch (Exception error) {
            outcome = new ResumableTransfer.Outcome(seed.confirmedBytes(), seed.prefixSha256(), seed.remote(), seed.reason(),
                    error);
        }
        synchronized (control) {
            try {
                if (outcome.failure() instanceof ResumableTransfer.PersistenceFailure)
                    return terminal(id, FAILED, DownloadResult.Status.FAILED, DownloadResult.Error.PERSISTENCE,
                            "Resume checkpoint failed (" + outcome.failure().getCause().getClass().getSimpleName() + "); pause/completion not confirmed.", outcome);
                if (control.stop() != DownloadControl.Stop.NONE) return stopped(id, control, outcome);
                if (outcome.failure() != null) {
                    var error = outcome.failure();
                    boolean timeout = error instanceof java.util.concurrent.TimeoutException || error instanceof java.net.http.HttpTimeoutException;
                    return terminal(id, FAILED, DownloadResult.Status.FAILED, error instanceof FileAlreadyExistsException ? DownloadResult.Error.DESTINATION
                                    : timeout ? DownloadResult.Error.TIMEOUT : DownloadResult.Error.IO,
                            "Transfer failed; checkpoint retained (" + error.getClass().getSimpleName() + ").", outcome);
                }
                store.transition(id, VERIFYING, outcome.reason());
                faults.check(FailureInjector.Point.BEFORE_RESUME_VERIFICATION, id);
                if (control.stop() != DownloadControl.Stop.NONE) return stopped(id, control, outcome);
                String expected = store.get(id).expectedSha256();
                if (expected != null && !expected.equals(outcome.hash()))
                    return terminal(id, FAILED, DownloadResult.Status.FAILED, DownloadResult.Error.CHECKSUM, "Full-file SHA-256 verification failed; partial retained.", outcome);
                DownloadJob previous = store.get(id);
                DownloadJob prepared = store.saveChecked(previous, previous.prepared(outcome.bytes(), outcome.hash()));
                if (!FileEvidence.verified(stage, prepared) || !seed.identity().equals(filesystem.capture(stage))) {
                    store.saveChecked(prepared, prepared.transition(CONFLICT, "Staging evidence changed during verification; no publication."));
                    return result(id, DownloadResult.Status.FAILED, DownloadResult.Error.IO, "Staging identity/content conflict.", outcome);
                }
                faults.check(FailureInjector.Point.AFTER_PREPARED_CHECKPOINT);
                Files.createLink(Path.of(prepared.destination()), stage); // Never replace a destination.
                faults.check(FailureInjector.Point.AFTER_LINK_BEFORE_COMPLETION);
                if (!FileEvidence.verified(Path.of(prepared.destination()), prepared)) throw new IOException("Published evidence changed; recovery required.");
                store.saveChecked(prepared, prepared.transition(COMPLETED, outcome.reason()));
                if (seed.handoff()) {
                    faults.check(FailureInjector.Point.AFTER_COMPLETION_BEFORE_HANDOFF, id);
                    handoffs.save(handoffs.get(id).phase(HandoffJournal.Phase.HANDED_OFF));
                    faults.check(FailureInjector.Point.AFTER_HANDOFF_COMMIT);
                }
                faults.check(FailureInjector.Point.AFTER_COMPLETION_BEFORE_CLEANUP);
                return complete(seed, outcome);
            } catch (IOException error) {
                DownloadJob current = store.get(id);
                if (current.status() == COMPLETED && (!seed.handoff() || handedOff(id))) return complete(seed, outcome);
                if (Set.of(DOWNLOADING, VERIFYING, PAUSE_REQUESTED).contains(current.status()))
                    store.saveChecked(current, current.transition(FAILED, "Required state or filesystem operation failed; evidence retained."));
                return result(id, DownloadResult.Status.FAILED, error instanceof FileAlreadyExistsException ? DownloadResult.Error.DESTINATION : DownloadResult.Error.PERSISTENCE,
                        "Required commit/publication failed; recovery evidence retained.", outcome);
            } finally { control.finished(); }
        }
    }
    private boolean handedOff(String id) {
        var entry = handoffs.get(id); return entry != null && (entry.phase() == HandoffJournal.Phase.HANDED_OFF || entry.phase() == HandoffJournal.Phase.RELEASED);
    }
    private PersistentDownloads.Execution complete(ResumeJournal.Entry seed, ResumableTransfer.Outcome outcome) {
        String warning = "";
        if (seed.handoff()) {
            handoffCleanup.accept(store.get(seed.jobId()));
            if (handoffs.get(seed.jobId()).phase() != HandoffJournal.Phase.RELEASED) warning = " Evidence cleanup deferred.";
        } else {
            var released = filesystem.release(Path.of(seed.stagingPath()), seed.identity());
            if (released.outcome() != WindowsWitnessCleanup.Outcome.RELEASED && released.outcome() != WindowsWitnessCleanup.Outcome.ABSENT) warning = " Staging cleanup deferred.";
        }
        return result(seed.jobId(), DownloadResult.Status.COMPLETED, DownloadResult.Error.NONE, "Download completed and verified." + warning, outcome);
    }
    private PersistentDownloads.Execution stopped(String id, DownloadControl control, ResumableTransfer.Outcome outcome) throws IOException {
        ResumeJournal.Entry committed = resumes.get(id);
        if (committed.confirmedBytes() != outcome.bytes() || !committed.prefixSha256().equals(outcome.hash()))
            return terminal(id, FAILED, DownloadResult.Status.FAILED, DownloadResult.Error.PERSISTENCE, "Stop checkpoint could not be confirmed.", outcome);
        boolean pause = control.stop() == DownloadControl.Stop.PAUSE;
        if (pause && validate(committed, store.get(id)) != null)
            return terminal(id, FAILED, DownloadResult.Status.FAILED, DownloadResult.Error.IO, "Partial identity/integrity changed; pause not confirmed.", outcome);
        return terminal(id, pause ? PAUSED : CANCELLED, pause ? DownloadResult.Status.PAUSED : DownloadResult.Status.CANCELLED,
                pause ? DownloadResult.Error.NONE : DownloadResult.Error.CANCELLED,
                pause ? "Paused: writes stopped and checkpoint committed." : "Cancelled: writes stopped; partial retained for explicit recovery.", outcome);
    }
    private PersistentDownloads.Execution terminal(String id, JobStatus state, DownloadResult.Status resultState,
                                                  DownloadResult.Error code, String message, ResumableTransfer.Outcome outcome) throws IOException {
        store.transition(id, state, message); return result(id, resultState, code, message, outcome);
    }
    private PersistentDownloads.Execution result(String id, DownloadResult.Status status, DownloadResult.Error error, String message, ResumableTransfer.Outcome outcome) {
        var job = store.get(id);
        return new PersistentDownloads.Execution(job, new DownloadResult(status, Path.of(job.destination()), outcome.bytes(), outcome.hash(), error, message));
    }

    /** Handles only explicitly resumable, non-published work. No automatic network or deletion during recovery. */
    boolean recover(DownloadJob job) throws IOException {
        var entry = resumes.get(job.id());
        if (entry == null || Set.of(COMPLETED, CONFLICT).contains(job.status())) return false;
        if (job.status() == PUBLISHING && Files.exists(Path.of(job.destination()), LinkOption.NOFOLLOW_LINKS)) return false;
        String invalid = validate(entry, job);
        boolean active = Set.of(CREATED, DOWNLOADING, PAUSE_REQUESTED, RESUME_REQUESTED, VERIFYING, PUBLISHING).contains(job.status());
        if (active || invalid != null && job.status() == PAUSED) {
            String diagnostic = invalid == null ? "Interrupted; validated checkpoint retained for explicit resume."
                    : "Interrupted; checkpoint cannot be trusted (" + invalid + "). Resume will restart from zero; files preserved.";
            store.saveChecked(job, job.transition(INTERRUPTED, diagnostic));
        }
        if (invalid != null) notes.add("Job " + job.id() + ": " + invalid + "; evidence preserved, restart-from-zero required.");
        return true;
    }

    private String validate(ResumeJournal.Entry entry, DownloadJob job) {
        if (!entry.matches(job)) return "checkpoint/job identity or attempt differs";
        Path stage = Path.of(entry.stagingPath()), owner = Path.of(entry.ownershipPath());
        try {
            if (!entry.identity().equals(filesystem.capture(stage)) || !entry.identity().equals(filesystem.capture(owner)) || !Files.isSameFile(stage, owner))
                return "managed partial identity changed";
            try (var guard = filesystem.guard(stage, entry.identity()); var channel = FileChannel.open(stage, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
                if (channel.size() < entry.confirmedBytes()) return "partial is shorter than the committed prefix";
                MessageDigest digest = ResumableTransfer.sha256(); ByteBuffer buffer = ByteBuffer.allocate(64 * 1024); long remaining = entry.confirmedBytes();
                while (remaining > 0) {
                    buffer.clear(); buffer.limit((int)Math.min(buffer.capacity(), remaining));
                    int read = channel.read(buffer); if (read < 0) return "partial ended during validation";
                    remaining -= read; buffer.flip(); digest.update(buffer);
                }
                if (!ResumableTransfer.hash(digest).equals(entry.prefixSha256())) return "partial prefix hash differs";
            }
        } catch (Exception error) { return "partial missing, inaccessible, or filesystem identity unsupported"; }
        return null;
    }
    @Override public void close() { transfer.close(); }
}
