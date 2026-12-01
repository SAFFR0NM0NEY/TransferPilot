package com.transferpilot.cli;

import com.transferpilot.download.*;
import com.transferpilot.jobs.PersistentDownloads;
import java.io.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/** One worker for one job. Commands act only inside this process, never through a network channel. */
final class InteractiveDownloadCli {
    private InteractiveDownloadCli() { }
    static int run(PersistentDownloads service, DownloadRequest request, String resumeId, boolean handoff,
                   BufferedReader input, PrintStream output, AtomicReference<DownloadControl> shutdownControl) throws IOException {
        DownloadControl control = new DownloadControl(); shutdownControl.set(control);
        String id = resumeId;
        try (var worker = Executors.newSingleThreadExecutor()) {
            DownloadControl initial = control;
            Future<PersistentDownloads.Execution> pending = resumeId == null
                    ? worker.submit(() -> service.startResumable(request, initial, handoff))
                    : worker.submit(() -> service.resume(resumeId, initial));
            try {
            output.println("Commands: pause, resume, cancel, status, wait, quit. EOF pauses active work.");
            while (true) {
                String command = input.readLine();
                if (command == null || command.trim().equalsIgnoreCase("quit")) {
                    if (!pending.isDone() && !control.pause()) control.cancel();
                    return print(await(pending), output);
                }
                switch (command.trim().toLowerCase(java.util.Locale.ROOT)) {
                    case "pause" -> {
                        if (control.pause()) { var done = await(pending); id = done.job().id(); print(done, output); }
                        else output.println("Pause not accepted: preparing, stopping, or already terminal.");
                    }
                    case "cancel" -> { control.cancel(); var done = await(pending); id = done.job().id(); print(done, output); }
                    case "resume" -> {
                        if (!pending.isDone()) { output.println("Wait for the current operation to stop first."); break; }
                        var previous = await(pending); id = previous.job().id();
                        if (previous.job().status() == com.transferpilot.jobs.JobStatus.COMPLETED) { output.println("Job is already completed."); break; }
                        control = new DownloadControl(); shutdownControl.set(control);
                        DownloadControl next = control; String jobId = id;
                        pending = worker.submit(() -> service.resume(jobId, next));
                    }
                    case "status" -> {
                        String jobId = control.jobId() == null ? id : control.jobId();
                        output.println(jobId == null ? "Preparing job." : jobId + " " + service.status(jobId).status());
                    }
                    case "wait" -> {
                        var done = await(pending); id = done.job().id(); int code = print(done, output);
                        if (done.job().status() == com.transferpilot.jobs.JobStatus.COMPLETED) return code;
                    }
                    default -> output.println("Unknown command. Use pause, resume, cancel, status, wait, quit.");
                }
            }
            } finally {
                if (!pending.isDone()) { control.cancel(); await(pending); }
            }
        } finally { shutdownControl.set(null); }
    }
    private static PersistentDownloads.Execution await(Future<PersistentDownloads.Execution> future) throws IOException {
        try { return future.get(); }
        catch (InterruptedException error) { Thread.currentThread().interrupt(); throw new IOException("Interactive wait interrupted.", error); }
        catch (ExecutionException error) { throw new IOException("Download operation failed; state/evidence retained.", error.getCause()); }
    }
    private static int print(PersistentDownloads.Execution execution, PrintStream output) {
        output.println(execution.job().id() + " " + execution.job().status() + ": " + execution.result().message());
        return execution.result().status() == DownloadResult.Status.COMPLETED || execution.result().status() == DownloadResult.Status.PAUSED ? 0 : 1;
    }
}
