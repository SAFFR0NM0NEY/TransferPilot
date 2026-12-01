package com.transferpilot.cli;

import com.transferpilot.download.DownloadRequest;
import com.transferpilot.jobs.*;
import java.io.*;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;

/** Opt-in demonstration only. Full UI-free service API remains the product integration boundary. */
final class QueueProgressCli {
    private QueueProgressCli() { }
    static int run(Path data, boolean handoff, String[] args, BufferedReader input, PrintStream output) throws IOException {
        boolean status = args.length == 1 && args[0].equals("status");
        boolean live = args.length >= 3 && args[0].equals("run") && args.length % 2 == 1 && args.length <= 17;
        if ((!status && !live) || status && handoff) {
            output.println("Usage: [--data-dir PATH] [--handoff] queue-progress run URL DEST [URL DEST ...] (up to 8)");
            output.println("       [--data-dir PATH] queue-progress status (inspection only)"); return 2;
        }
        try (var queue = new DownloadQueueService(data)) {
            if (status) { render(queue.progress(), output); return 0; }
            Thread hook = new Thread(queue::requestShutdown, "transferpilot-progress-cli-stop");
            Runtime.getRuntime().addShutdownHook(hook);
            try {
                List<String> submitted = new ArrayList<>();
                for (int i=1; i<args.length; i+=2) submitted.add(queue.submit(new DownloadRequest(URI.create(args[i]), Path.of(args[i+1])), handoff));
                AtomicReference<ProgressSnapshot> latest = new AtomicReference<>(queue.progress());
                try (var subscription = queue.subscribe(latest::set)) {
                    output.println("Commands: pause ID, resume ID, retry ID, cancel ID, status, quit. Inspecting status never starts dispatch.");
                    queue.start(); long nextPrint = 0;
                    while (true) {
                        ProgressSnapshot snapshot = queue.progress();
                        if (System.nanoTime() - nextPrint >= 0) { render(latest.get(), output); nextPrint = System.nanoTime() + 1_000_000_000L; }
                        if (input.ready()) {
                            String line = input.readLine(); if (line == null || line.trim().equalsIgnoreCase("quit")) { render(queue.progress(), output); return 0; }
                            String[] command = line.trim().split("\\s+", 2);
                            try {
                                if (command[0].equals("status")) render(queue.progress(), output);
                                else if (command.length == 2) {
                                    var result = switch (command[0]) {
                                        case "pause" -> queue.pause(command[1]); case "resume" -> queue.resume(command[1]);
                                        case "retry" -> queue.retry(command[1]); case "cancel" -> queue.cancel(command[1]);
                                        default -> throw new IllegalArgumentException();
                                    };
                                    output.println(command[0]+" "+result);
                                } else output.println("Use pause/resume/retry/cancel ID, status or quit.");
                            } catch (IllegalArgumentException invalid) { output.println("Command is not applicable to that job."); }
                        }
                        boolean terminal = submitted.stream().allMatch(id -> snapshot.jobs().stream().anyMatch(job -> job.id().equals(id)
                                && Set.of(ProgressSnapshot.State.COMPLETED, ProgressSnapshot.State.FAILED, ProgressSnapshot.State.CANCELLED,
                                ProgressSnapshot.State.CONFLICT, ProgressSnapshot.State.RECOVERY_HOLD).contains(job.state())));
                        if (terminal || snapshot.queue().degraded()) {
                            render(snapshot, output); return snapshot.jobs().stream().filter(job -> submitted.contains(job.id())).allMatch(ProgressSnapshot.JobProgress::completed) ? 0 : 1;
                        }
                        if (snapshot.queue().state() == DownloadQueueService.ServiceState.CLOSED) return 1;
                        try { Thread.sleep(50); } catch (InterruptedException error) { Thread.currentThread().interrupt(); throw new IOException("Progress demo interrupted.", error); }
                    }
                }
            } finally { try { Runtime.getRuntime().removeShutdownHook(hook); } catch (IllegalStateException stopping) { } }
        } catch (IllegalArgumentException invalid) { output.println("Invalid progress command or download request."); return 2; }
    }
    private static void render(ProgressSnapshot snapshot, PrintStream output) {
        var queue = snapshot.queue();
        output.println("Queue "+queue.state()+" active="+queue.active()+" waiting="+queue.waiting()+" held="+queue.held()+" completed="+queue.completed()+" failed="+queue.failed()+" limit="+queue.concurrency());
        List<ProgressSnapshot.JobProgress> rows = new ArrayList<>(snapshot.jobs()); Collections.reverse(rows);
        rows.sort(Comparator.comparingInt(job -> switch (job.state()) {
            case PREPARING, DOWNLOADING, PAUSE_REQUESTED, RESUME_REQUESTED, VERIFYING, PUBLISHING -> 0;
            case WAITING, PAUSED, HELD, RECOVERY_HOLD -> 1;
            default -> 2;
        }));
        rows.stream().limit(8).forEach(job -> output.printf(Locale.ROOT,"%s %-32s %-16s %6s %9.2f KiB/s received=%d durable=%d%n",
                job.id(), clean(job.filename()), job.state(), job.percentage()==null?"?":String.format(Locale.ROOT,"%.1f%%",job.percentage()),job.bytesPerSecond()/1024,job.bytesReceived(),job.confirmedBytes()));
    }
    private static String clean(String value) { String clean=value.replaceAll("[\\p{Cntrl}]","?"); return clean.length()>32?clean.substring(0,29)+"...":clean; }
}
