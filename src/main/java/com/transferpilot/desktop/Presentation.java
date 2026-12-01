package com.transferpilot.desktop;

import com.transferpilot.download.DownloadRequest;
import com.transferpilot.jobs.DownloadQueueService.CommandResult;
import com.transferpilot.jobs.ProgressSnapshot;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;

/** Pure presentation rules: no toolkit, filesystem access, or raw service diagnostics. */
public final class Presentation {
    private Presentation() { }
    public static String status(Enum<?> state) {
        String text = state.name().toLowerCase(Locale.ROOT).replace('_', ' ');
        return Character.toUpperCase(text.charAt(0)) + text.substring(1);
    }
    public static String bytes(long n) {
        if (n < 1024) return n + " B";
        if (n < 1048576) return String.format(Locale.ROOT, "%.1f KiB", n / 1024d);
        if (n < 1073741824) return String.format(Locale.ROOT, "%.1f MiB", n / 1048576d);
        return String.format(Locale.ROOT, "%.2f GiB", n / 1073741824d);
    }
    public static String percentage(ProgressSnapshot.JobProgress job) {
        return job.percentage() == null ? "Unknown length" : String.format(Locale.ROOT, "%.1f%%", job.percentage());
    }
    public static String eta(Long seconds) {
        return seconds == null ? "—" : seconds < 60 ? seconds + " s" : seconds / 60 + " min " + seconds % 60 + " s";
    }
    public static String speed(ProgressSnapshot.JobProgress job) {
        if (job.state() != ProgressSnapshot.State.DOWNLOADING) return "—";
        return job.bytesPerSecond() > 0 && Double.isFinite(job.bytesPerSecond())
                ? bytes((long) job.bytesPerSecond()) + "/s" : "Measuring…";
    }
    public static String tone(ProgressSnapshot.State state) {
        return switch (state) {
            case COMPLETED -> "success";
            case FAILED, CONFLICT -> "error";
            case HELD, PAUSED, PAUSE_REQUESTED, RESUME_REQUESTED, INTERRUPTED, RECOVERY_HOLD -> "warning";
            default -> "neutral";
        };
    }
    public static String guidance(ProgressSnapshot.JobProgress job) {
        return switch (job.state()) {
            case FAILED -> failureExplanation(job.failureCode()) + " Evidence is retained. Retry is available only when the stored state supports it.";
            case CONFLICT, RECOVERY_HOLD -> "Recovery needs attention. Evidence is preserved; inspect the data folder and resolve ownership or destination conflicts before retrying.";
            case PAUSE_REQUESTED -> "Pause requested. Wait for writes and the durable checkpoint to finish; the transfer is not yet confirmed paused.";
            case RESUME_REQUESTED -> "Resume requested. Stored evidence and the remote representation must be validated before transfer continues.";
            case PAUSED -> "Pause checkpoint committed. Resume becomes available after the worker releases its slot.";
            case VERIFYING -> "Verifying content. Received bytes do not yet mean successful completion.";
            case PUBLISHING -> "Publishing without overwriting the destination. Completion is not yet committed.";
            case COMPLETED -> "Verified transaction completed. History is not a guarantee against subsequent external file changes.";
            default -> job.information();
        };
    }
    public static String failureExplanation(String code) {
        return switch (code == null ? "" : code) {
            case "TIMEOUT" -> "The transfer timed out. Check connectivity and retry when available.";
            case "HTTP" -> "The server could not provide the requested file. Check source availability before retrying.";
            case "REDIRECT" -> "A redirect was rejected or the redirect limit was reached. Check the download source.";
            case "LENGTH" -> "The received length did not match the response. This is not a verified completion.";
            case "CHECKSUM" -> "SHA-256 verification failed. The content is not a verified completion.";
            case "DESTINATION" -> "The destination may be occupied, inaccessible or on an unsupported filesystem. Existing files are never overwritten.";
            case "PERSISTENCE" -> "Required local state could not be committed. Preserve the data folder and check storage access.";
            case "IO" -> "A file or connection operation failed. Check available storage, permissions and connectivity.";
            default -> "The transfer failed. Review the error category and retained state before retrying.";
        };
    }
    public static String storage(com.transferpilot.jobs.PersistentDownloads.RetainedStorage storage) {
        return "Known retained logical content: " + bytes(storage.knownLogicalBytes()) + " (" + storage.knownLogicalBytes()
                + " bytes) • " + storage.knownFileObjects() + " file objects • " + storage.uncertainEntries() + " uncertain entries\n"
                + "Observed at refresh; hard links are deduplicated. This is not allocated disk space or additional storage exclusively used by witnesses. "
                + "Unrecognized or inaccessible evidence may be unmeasured. No files are removed.";
    }
    public static String command(CommandResult result) {
        return switch (result) {
            case ACCEPTED -> "Request accepted; waiting for the confirmed transfer state.";
            case APPLIED -> "Change committed.";
            case ALREADY_TERMINAL -> "Transfer is already terminal; no change required.";
        };
    }
    public static DownloadRequest request(String url, String destination, String sha) {
        URI source;
        try {
            source = URI.create(url.trim()); DownloadRequest.validateSource(source);
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("Download URL: enter an HTTP(S) address with a host, without embedded credentials or a fragment.");
        }
        Path target;
        try {
            if (destination.isBlank()) throw new IllegalArgumentException();
            target = Path.of(destination.trim()).toAbsolutePath().normalize();
            if (target.getFileName() == null) throw new IllegalArgumentException();
        } catch (RuntimeException invalid) { throw new IllegalArgumentException("Destination: choose a new filename in an existing writable folder."); }
        String expected = sha == null || sha.isBlank() ? null : sha.trim();
        if (expected != null && !expected.matches("(?i)[0-9a-f]{64}")) throw new IllegalArgumentException("Expected SHA-256: use exactly 64 hexadecimal characters, or leave this field empty.");
        // Deliberately do not propagate URI parser exceptions or sensitive query values.
        return new DownloadRequest(source, target, expected, Duration.ofMinutes(5), 5);
    }
    public static void concurrency(int requested, int occupied) {
        if (requested < 1 || requested > 4) throw new IllegalArgumentException("Concurrency must be between 1 and 4.");
        if (requested < occupied) throw new IllegalArgumentException("Cannot reduce the limit below " + occupied + " occupied slots. Pause transfers or wait for completion first.");
    }
    public static boolean history(ProgressSnapshot.State state) {
        return switch (state) {
            case WAITING, PREPARING, DOWNLOADING, PAUSE_REQUESTED, RESUME_REQUESTED, VERIFYING, PUBLISHING -> false;
            default -> true;
        };
    }
}
