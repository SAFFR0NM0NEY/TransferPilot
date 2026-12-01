package com.transferpilot.cli;

import com.transferpilot.download.*;
import com.transferpilot.jobs.*;
import java.io.IOException;
import java.net.URI;
import java.nio.file.*;
import java.time.Duration;
import java.util.Arrays;

/** Temporary development entry point; not the future JavaFX interface. */
public final class TransferPilotCli {
    private TransferPilotCli() { }
    public static void main(String[] args) { System.exit(run(args)); }

    static int run(String[] arguments) {
        CancellationToken token = new CancellationToken();
        var activeControl = new java.util.concurrent.atomic.AtomicReference<DownloadControl>();
        Thread hook = new Thread(() -> { token.cancel(); var control = activeControl.get(); if (control != null) control.cancel(); }, "transferpilot-cancel");
        boolean registered = false;
        try {
            String[] args = arguments;
            Path data = defaultDataDirectory();
            if (args.length >= 2 && args[0].equals("--data-dir")) {
                data = Path.of(args[1]); args = Arrays.copyOfRange(args, 2, args.length);
            }
            boolean handoff = args.length > 0 && args[0].equals("--handoff");
            if (handoff) args = Arrays.copyOfRange(args, 1, args.length);
            if (args.length > 0 && args[0].equals("queue-progress"))
                return QueueProgressCli.run(data, handoff, Arrays.copyOfRange(args, 1, args.length),
                        new java.io.BufferedReader(new java.io.InputStreamReader(System.in)), System.out);
            boolean interactive = args.length > 0 && args[0].equals("interactive");
            if (interactive) args = Arrays.copyOfRange(args, 1, args.length);
            boolean resume = args.length == 2 && args[0].equals("resume");
            boolean interactiveResume = args.length == 2 && args[0].equals("interactive-resume");
            if (handoff && (resume || interactiveResume)) throw new IllegalArgumentException("Resume uses the saved ownership contract; do not add --handoff.");
            boolean history = args.length == 1 && args[0].equals("history");
            boolean recover = args.length == 1 && args[0].equals("recover");
            boolean status = args.length == 2 && args[0].equals("status");
            boolean retry = args.length == 2 && args[0].equals("retry");
            boolean evidence = args.length == 1 && args[0].equals("evidence");
            DownloadRequest request = null;
            if (!history && !recover && !status && !retry && !evidence && !resume && !interactiveResume) {
                if (args.length < 2 || args.length > 4) { usage(); return 2; }
                request = new DownloadRequest(URI.create(args[0]), Path.of(args[1]),
                        args.length >= 3 && !args[2].equals("-") ? args[2] : null,
                        Duration.ofSeconds(args.length == 4 ? Long.parseLong(args[3]) : 300), 5);
            }
            Runtime.getRuntime().addShutdownHook(hook); registered = true;
            try (var downloads = new PersistentDownloads(data)) {
                for (String note : downloads.recoveryNotes()) System.err.println("Recovery: " + note);
                if (interactive || interactiveResume)
                    return InteractiveDownloadCli.run(downloads, request, interactiveResume ? args[1] : null, handoff,
                            new java.io.BufferedReader(new java.io.InputStreamReader(System.in)), System.out, activeControl);
                if (history || recover) {
                    for (DownloadJob job : downloads.history()) print(job);
                    return 0;
                }
                if (status) { print(downloads.status(args[1])); return 0; }
                if (evidence) {
                    var storage = downloads.retainedStorage();
                    System.out.println("Retained logical bytes: " + storage.knownLogicalBytes() + "; known file objects: "
                            + storage.knownFileObjects() + "; uncertain entries: " + storage.uncertainEntries());
                    for (DownloadJob job : downloads.history())
                        if (job.ownershipPath() != null && Files.exists(Path.of(job.ownershipPath()), LinkOption.NOFOLLOW_LINKS))
                            System.out.println(job.id() + " " + job.status() + " witness=" + job.ownershipPath());
                    return 0;
                }
                DownloadControl resumeControl = new DownloadControl();
                if (resume) activeControl.set(resumeControl);
                var execution = resume ? downloads.resume(args[1], resumeControl) : retry ? downloads.retry(args[1], token) : handoff
                        ? downloads.downloadWithHandoff(request, token) : downloads.download(request, token);
                print(execution.job());
                DownloadResult result = execution.result();
                System.out.println(result.status() + ": " + result.message());
                if (result.status() == DownloadResult.Status.COMPLETED)
                    System.out.println(result.destination() + "\nBytes: " + result.bytes() + "\nSHA-256: " + result.sha256());
                return result.status() == DownloadResult.Status.COMPLETED ? 0 : 1;
            }
        } catch (IllegalArgumentException error) { System.err.println(error.getMessage()); return 2; }
        catch (IOException error) {
            System.err.println("Persistent operation failed (" + error.getClass().getSimpleName()
                    + "). State and destination were not reset; inspect the data directory. "
                    + "It may be locked, corrupt, inaccessible, or on an unsupported filesystem.");
            return 1;
        } finally {
            if (registered) try { Runtime.getRuntime().removeShutdownHook(hook); }
            catch (IllegalStateException shuttingDown) { /* JVM is stopping. */ }
        }
    }

    private static void print(DownloadJob job) {
        // History intentionally omits source URLs: query strings may contain credentials.
        System.out.println(job.id() + "  " + job.status() + "  " + job.destination());
        if (job.diagnostic() != null) System.out.println("  " + job.diagnostic());
    }

    static Path defaultDataDirectory() {
        String override = System.getProperty("transferpilot.dataDir");
        if (override != null) return Path.of(override);
        try {
            Path location = Path.of(TransferPilotCli.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            Path application = location.getParent();
            if (application.getFileName().toString().equals("target")) application = application.getParent();
            return application.resolve(".transferpilot-data");
        } catch (java.net.URISyntaxException error) { throw new IllegalStateException("Cannot locate application folder.", error); }
    }

    private static void usage() {
        System.err.println("       java -jar transferpilot.jar [--data-dir PATH] [--handoff] queue-progress run URL DEST [URL DEST ...] | queue-progress status");
        System.err.println("Usage: java -jar transferpilot.jar [--data-dir PATH] [--handoff] URL DESTINATION [SHA256|-] [TIMEOUT_SECONDS]");
        System.err.println("       java -jar transferpilot.jar [--data-dir PATH] history|recover|evidence|status JOB_ID|retry JOB_ID");
        System.err.println("       java -jar transferpilot.jar [--data-dir PATH] [--handoff] interactive URL DESTINATION [SHA256|-] [TIMEOUT_SECONDS]");
        System.err.println("       java -jar transferpilot.jar [--data-dir PATH] resume JOB_ID | interactive-resume JOB_ID");
    }
}
