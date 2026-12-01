package com.transferpilot.download;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.Flow;
import java.util.regex.Pattern;

/** One sequential HTTP stream into an already validated managed partial. Publication belongs to the service. */
public final class ResumableTransfer implements AutoCloseable {
    private final HttpClient client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER)
            .connectTimeout(Duration.ofSeconds(15)).build();
    @FunctionalInterface public interface Checkpoint { void save(long bytes, String hash, RemoteResource remote, String reason) throws IOException; }
    public record Outcome(long bytes, String hash, RemoteResource remote, String reason, Exception failure) { }
    public static final class PersistenceFailure extends IOException {
        public PersistenceFailure(IOException cause) { super("Resume checkpoint commit failed.", cause); }
    }
    private static final Pattern RANGE = Pattern.compile("bytes ([0-9]+)-([0-9]+)/([0-9]+)");

    public Outcome transfer(DownloadRequest request, Path staging, long offset, RemoteResource previous,
                            String reason, DownloadControl control, Checkpoint checkpoint) {
        long deadline = System.nanoTime() + request.timeout().toNanos();
        long[] bytes = {offset}; String[] note = {reason}; RemoteResource[] remote = {previous};
        MessageDigest[] digest = {sha256()}; Exception failure = null;
        try (var file = FileChannel.open(staging, StandardOpenOption.READ, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
             var lock = file.lock()) {
            if (file.size() != offset) throw new IOException("Partial size changed before transfer.");
            ByteBuffer buffer = ByteBuffer.allocate(64 * 1024);
            while (file.read(buffer) != -1) { buffer.flip(); digest[0].update(buffer); buffer.clear(); }
            file.position(offset);
            boolean ranged = offset > 0 && previous != null && previous.strongEtag() != null;
            if (offset > 0 && !ranged) note[0] = "Restarted from zero: no usable strong ETag (Last-Modified alone is insufficient).";
            try {
                for (int attempt = 0; attempt < 2; attempt++) {
                    check(control);
                    var response = request(request, ranged ? offset : 0, ranged ? previous.strongEtag() : null, control, deadline);
                    int status = response.statusCode();
                    String etag = single(response, "ETag");
                    if (!RemoteResource.isStrongEtag(etag)) etag = null;
                    String modified = single(response, "Last-Modified");
                    if (modified != null && modified.length() > 128) modified = null;
                    Long length;
                    try { length = contentLength(response); }
                    catch (IOException error) { discard(response.body()); throw error; }
                    var encodings = response.headers().allValues("Content-Encoding");
                    if (!encodings.isEmpty() && (encodings.size() != 1 || !encodings.getFirst().equalsIgnoreCase("identity"))) {
                        discard(response.body()); throw new IOException("Unsupported Content-Encoding.");
                    }
                    long expected;
                    if (ranged && status == 206) {
                        Long total = validRange(response, offset, previous, etag, length);
                        if (total == null) {
                            discard(response.body()); note[0] = "Restarted from zero: inconsistent validator, resource URI or Content-Range.";
                            ranged = false; continue;
                        }
                        remote[0] = new RemoteResource(response.uri().toString(), etag, modified, total);
                        expected = total - offset;
                        control.progressSink().begin(offset, total, System.nanoTime());
                    } else if (ranged && status == 416) {
                        discard(response.body()); note[0] = "Restarted from zero: HTTP 416 cannot establish a safe continuation.";
                        ranged = false; continue;
                    } else if (status == 200) {
                        if (ranged) note[0] = "Restarted from zero: server returned HTTP 200 to Range/If-Range.";
                        RemoteResource fresh = new RemoteResource(response.uri().toString(), etag, modified, length);
                        // Persist zero BEFORE truncating the proven-owned partial. A failed save leaves it intact.
                        try { checkpoint.save(0, hash(sha256()), fresh, note[0]); }
                        catch (IOException error) { discard(response.body()); throw error; }
                        file.truncate(0); file.position(0); bytes[0] = 0; digest[0] = sha256(); remote[0] = fresh; expected = length == null ? -1 : length;
                        control.progressSink().begin(0, length, System.nanoTime());
                    } else { discard(response.body()); throw new IOException("HTTP " + status + "."); }
                    long base = bytes[0]; long[] last = {base};
                    var body = new StreamingBody(file, digest[0], expected, received -> {
                        bytes[0] = base + received;
                        control.progressSink().written(bytes[0]);
                        if (bytes[0] - last[0] >= 256 * 1024) {
                            file.force(true); checkpoint.save(bytes[0], hash(digest[0]), remote[0], note[0]); last[0] = bytes[0];
                        }
                    });
                    try (var registration = control.transport().onCancel(body::cancel)) {
                        response.body().subscribe(body);
                        long received = body.completion.get(remaining(deadline).toNanos(), TimeUnit.NANOSECONDS);
                        bytes[0] = base + received;
                        control.progressSink().written(bytes[0]);
                        if (expected >= 0 && received != expected) throw new IOException("Truncated HTTP response.");
                    } finally { body.stop(); control.progressSink().stopped(bytes[0]); }
                    break;
                }
                check(control);
            } finally {
                // stop() above waits for writes; this checkpoint is never a claim of PAUSED by itself.
                digest[0] = sha256(); file.position(0); buffer.clear();
                while (file.read(buffer) != -1) { buffer.flip(); digest[0].update(buffer); buffer.clear(); }
                bytes[0] = file.size();
                control.progressSink().stopped(bytes[0]);
                file.force(true);
                checkpoint.save(bytes[0], hash(digest[0]), remote[0], note[0]);
            }
        } catch (Exception error) {
            while (error instanceof ExecutionException && error.getCause() instanceof Exception nested) error = nested;
            if (error instanceof InterruptedException) { Thread.currentThread().interrupt(); control.cancel(); }
            failure = error;
        }
        return new Outcome(bytes[0], hash(digest[0]), remote[0], note[0], failure);
    }

    private HttpResponse<Flow.Publisher<List<ByteBuffer>>> request(DownloadRequest request, long offset, String etag,
                                                                 DownloadControl control, long deadline) throws Exception {
        URI uri = request.source();
        for (int redirects = 0; ; redirects++) {
            var builder = HttpRequest.newBuilder(uri).timeout(remaining(deadline)).header("Accept-Encoding", "identity").GET();
            if (etag != null) builder.header("Range", "bytes=" + offset + "-").header("If-Range", etag);
            var pending = client.sendAsync(builder.build(), HttpResponse.BodyHandlers.ofPublisher());
            HttpResponse<Flow.Publisher<List<ByteBuffer>>> response;
            try (var registration = control.transport().onCancel(() -> pending.cancel(true))) {
                response = pending.get(remaining(deadline).toNanos(), TimeUnit.NANOSECONDS);
            } catch (Exception error) { pending.cancel(true); throw error; }
            int status = response.statusCode();
            if (!Set.of(301,302,303,307,308).contains(status)) return response;
            discard(response.body());
            if (redirects >= request.maxRedirects()) throw new IOException("Redirect limit exceeded.");
            uri = DownloadEngine.redirectTarget(uri, response.headers().firstValue("Location").orElseThrow(() -> new IOException("Missing redirect Location.")));
        }
    }
    private static Long validRange(HttpResponse<?> response, long offset, RemoteResource previous, String etag, Long length) {
        try {
            if (!Objects.equals(previous.strongEtag(), etag) || !previous.effectiveUri().equals(response.uri().toString())) return null;
            var match = RANGE.matcher(Objects.toString(single(response, "Content-Range"), ""));
            if (!match.matches()) return null;
            long start = Long.parseLong(match.group(1)), end = Long.parseLong(match.group(2)), total = Long.parseLong(match.group(3));
            if (start != offset || total <= offset || end != total - 1 || previous.totalLength() != null && previous.totalLength() != total
                    || length != null && length != total - offset) return null;
            return total;
        } catch (RuntimeException error) { return null; }
    }
    private static String single(HttpResponse<?> response, String name) {
        var values = response.headers().allValues(name); return values.size() == 1 ? values.getFirst() : null;
    }
    private static Long contentLength(HttpResponse<?> response) throws IOException {
        var values = response.headers().allValues("Content-Length");
        if (values.isEmpty()) return null;
        try {
            if (values.size() != 1 || !values.getFirst().matches("[0-9]+")) throw new NumberFormatException();
            return Long.parseLong(values.getFirst());
        } catch (NumberFormatException error) { throw new IOException("Invalid Content-Length."); }
    }
    private static void check(DownloadControl control) { if (control.transport().isCancelled()) throw new CancellationException(); }
    private static Duration remaining(long deadline) throws TimeoutException {
        long left = deadline - System.nanoTime(); if (left <= 0) throw new TimeoutException(); return Duration.ofNanos(left);
    }
    public static MessageDigest sha256() {
        try { return MessageDigest.getInstance("SHA-256"); } catch (java.security.NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }
    public static String hash(MessageDigest digest) {
        try { return HexFormat.of().formatHex(((MessageDigest)digest.clone()).digest()); }
        catch (CloneNotSupportedException error) { throw new IllegalStateException("JDK SHA-256 snapshot capability is required.", error); }
    }
    private static void discard(Flow.Publisher<List<ByteBuffer>> publisher) {
        publisher.subscribe(new Flow.Subscriber<>() {
            public void onSubscribe(Flow.Subscription subscription) { subscription.cancel(); }
            public void onNext(List<ByteBuffer> ignored) { }
            public void onError(Throwable ignored) { }
            public void onComplete() { }
        });
    }
    @Override public void close() { client.close(); }
}
