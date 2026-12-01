package com.transferpilot.download;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.nio.ByteBuffer;
import java.util.concurrent.*;
import java.util.concurrent.Flow;
import static com.transferpilot.download.DownloadResult.*;
import com.transferpilot.download.DownloadResult.Error;

/** Blocking application service; call off the JavaFX application thread. Owns no persistent state. */
public final class DownloadEngine implements AutoCloseable {
    private final HttpClient client = HttpClient.newBuilder()
            .followRedirects(HttpClient.Redirect.NEVER).connectTimeout(java.time.Duration.ofSeconds(15)).build();

    public DownloadResult download(DownloadRequest request, CancellationToken token) {
        return download(request, token, DownloadLifecycle.NONE);
    }

    public DownloadResult download(DownloadRequest request, CancellationToken token, DownloadLifecycle lifecycle) {
        java.util.Objects.requireNonNull(request); java.util.Objects.requireNonNull(token);
        java.util.Objects.requireNonNull(lifecycle);
        long deadline = System.nanoTime() + request.timeout().toNanos();
        Path destination = request.destination(), staging = null;
        long bytes = 0;
        String hash = null;
        boolean published = false;
        boolean retainEvidence = false;
        Status status = Status.FAILED;
        Error code = Error.IO;
        String message;
        try {
            checkCancellation(token);
            destination = destination.getParent().toRealPath().resolve(destination.getFileName());
            if (Files.exists(destination, LinkOption.NOFOLLOW_LINKS))
                throw new Failure(Error.DESTINATION, "Destination already exists.");
            staging = Files.createTempFile(destination.getParent(), ".transferpilot-", ".part");
            retainEvidence = lifecycle != DownloadLifecycle.NONE;
            lifecycle.stagingCreated(staging);
            MessageDigest digest = sha256();
            try (FileChannel file = FileChannel.open(staging, StandardOpenOption.WRITE)) {
                URI source = request.source();
                int redirects = 0;
                while (true) {
                    checkCancellation(token);
                    var httpRequest = HttpRequest.newBuilder(source).timeout(remaining(deadline))
                            .header("Accept-Encoding", "identity").header("User-Agent", "TransferPilot/0.1").GET().build();
                    var pending = client.sendAsync(httpRequest, HttpResponse.BodyHandlers.ofPublisher());
                    HttpResponse<Flow.Publisher<List<ByteBuffer>>> response;
                    try (var registration = token.onCancel(() -> pending.cancel(true))) {
                        response = await(pending, deadline);
                    } catch (Exception error) { pending.cancel(true); throw error; }
                    int httpStatus = response.statusCode();
                    if (isRedirect(httpStatus)) {
                        discard(response.body());
                        if (redirects++ >= request.maxRedirects()) throw new Failure(Error.REDIRECT, "Redirect limit exceeded.");
                        String location = response.headers().firstValue("Location")
                                .orElseThrow(() -> new Failure(Error.REDIRECT, "Redirect has no Location."));
                        source = redirectTarget(source, location);
                        continue;
                    }
                    if (httpStatus != 200) { discard(response.body()); throw new Failure(Error.HTTP, "HTTP " + httpStatus + "."); }
                    StreamingBody body = null;
                    try {
                        String encoding = response.headers().firstValue("Content-Encoding").orElse("identity");
                        if (!encoding.equalsIgnoreCase("identity")) throw new Failure(Error.HTTP, "Unsupported Content-Encoding.");
                        long length = response.headers().firstValueAsLong("Content-Length").orElse(-1);
                        if (length < -1) throw new Failure(Error.LENGTH, "Invalid Content-Length.");
                        body = new StreamingBody(file, digest, length);
                        StreamingBody active = body;
                        try (var registration = token.onCancel(active::cancel)) {
                            response.body().subscribe(body);
                            bytes = await(body.completion, deadline);
                        }
                        if (length >= 0 && bytes != length) throw new Failure(Error.LENGTH, "Response ended before Content-Length.");
                    } finally {
                        if (body != null) body.stop(); else discard(response.body());
                    }
                    break;
                }
                hash = HexFormat.of().formatHex(digest.digest());
                if (request.expectedSha256() != null && !request.expectedSha256().equals(hash))
                    throw new Failure(Error.CHECKSUM, "SHA-256 does not match the expected checksum.");
                checkCancellation(token); remaining(deadline);
                file.force(true);
            }
            // Persist verified evidence before creating the final directory entry.
            lifecycle.prepared(destination, staging, bytes, hash);
            retainEvidence = lifecycle != DownloadLifecycle.NONE;
            // A new hard link publishes complete bytes without REPLACE_EXISTING or a racy exists/move fallback.
            // Cancellation linearizes before publication, or loses to an already committed publication.
            synchronized (token) {
                checkCancellation(token); remaining(deadline);
                Files.createLink(destination, staging);
                published = true;
            }
            // Keep the staging hard link until the completion checkpoint succeeds.
            lifecycle.published(destination);
            retainEvidence = lifecycle.managesEvidence();
            status = Status.COMPLETED; code = Error.NONE; message = "Download completed and verified.";
        } catch (Exception error) {
            Throwable cause = error;
            while (cause instanceof ExecutionException && cause.getCause() != null) cause = cause.getCause();
            if (cause instanceof InterruptedException) Thread.currentThread().interrupt();
            if (token.isCancelled() || cause instanceof CancellationException || cause instanceof InterruptedException) {
                status = Status.CANCELLED; code = Error.CANCELLED; message = "Download cancelled.";
            } else if (cause instanceof TimeoutException || cause instanceof java.net.http.HttpTimeoutException) {
                code = Error.TIMEOUT; message = "Download exceeded its timeout.";
            } else if (cause instanceof Failure failure) { code = failure.code; message = failure.getMessage(); }
            else if (cause instanceof DownloadLifecycle.CheckpointException) {
                code = Error.PERSISTENCE; message = "Required persistent checkpoint failed; recovery is required.";
            }
            else if (cause instanceof FileAlreadyExistsException) { code = Error.DESTINATION; message = "Destination already exists."; }
            else if (cause instanceof UnsupportedOperationException) { code = Error.DESTINATION; message = "Destination filesystem does not support required hard-link publication."; }
            else { message = "Download failed: " + cause.getClass().getSimpleName() + ": " + cause.getMessage(); }
        }
        if (staging != null && !retainEvidence) {
            try { Files.deleteIfExists(staging); }
            catch (IOException error) {
                message += " Temporary file could not be removed: " + staging;
                // Publication has committed: never turn a successful publication into a failed retry.
            }
        }
        return new DownloadResult(status, destination, published ? bytes : 0, hash, code, message);
    }

    static URI redirectTarget(URI source, String location) throws Failure {
        try {
            URI target = source.resolve(location);
            DownloadRequest.validateSource(target);
            if ("https".equalsIgnoreCase(source.getScheme()) && !"https".equalsIgnoreCase(target.getScheme()))
                throw new IllegalArgumentException("HTTPS-to-HTTP redirect is forbidden.");
            return target;
        } catch (IllegalArgumentException error) { throw new Failure(Error.REDIRECT, "Unsafe or invalid redirect: " + error.getMessage()); }
    }

    private static boolean isRedirect(int status) { return status == 301 || status == 302 || status == 303 || status == 307 || status == 308; }
    private static java.time.Duration remaining(long deadline) throws TimeoutException {
        long nanos = deadline - System.nanoTime();
        if (nanos <= 0) throw new TimeoutException();
        return java.time.Duration.ofNanos(nanos);
    }
    private static <T> T await(CompletableFuture<T> future, long deadline) throws Exception {
        return future.get(remaining(deadline).toNanos(), TimeUnit.NANOSECONDS);
    }
    private static void checkCancellation(CancellationToken token) {
        if (token.isCancelled() || Thread.currentThread().isInterrupted()) throw new CancellationException();
    }
    private static MessageDigest sha256() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }
    private static void discard(Flow.Publisher<List<ByteBuffer>> publisher) {
        publisher.subscribe(new Flow.Subscriber<>() {
            public void onSubscribe(Flow.Subscription subscription) { subscription.cancel(); }
            public void onNext(List<ByteBuffer> buffers) { }
            public void onError(Throwable error) { }
            public void onComplete() { }
        });
    }
    @Override public void close() { client.close(); }
    static final class Failure extends IOException {
        final Error code;
        Failure(Error code, String message) { super(message); this.code = code; }
    }
}
