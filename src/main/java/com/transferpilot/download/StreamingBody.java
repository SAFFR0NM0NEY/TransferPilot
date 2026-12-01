package com.transferpilot.download;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.security.MessageDigest;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;

/** Backpressure keeps the application from buffering an entire response. */
final class StreamingBody implements Flow.Subscriber<List<ByteBuffer>> {
    final CompletableFuture<Long> completion = new CompletableFuture<>();
    private final FileChannel file;
    private final MessageDigest digest;
    private final long expected;
    private Flow.Subscription subscription;
    private long received;
    @FunctionalInterface interface Progress { void written(long received) throws IOException; }
    private final Progress progress;

    StreamingBody(FileChannel file, MessageDigest digest, long expected) {
        this(file, digest, expected, received -> { });
    }
    StreamingBody(FileChannel file, MessageDigest digest, long expected, Progress progress) {
        this.file = file; this.digest = digest; this.expected = expected;
        this.progress = progress;
    }

    @Override public synchronized void onSubscribe(Flow.Subscription next) {
        if (subscription != null || completion.isDone()) { next.cancel(); return; }
        subscription = next;
        next.request(1);
    }

    @Override public synchronized void onNext(List<ByteBuffer> buffers) {
        if (completion.isDone()) return;
        try {
            for (ByteBuffer buffer : buffers) {
                int size = buffer.remaining();
                if (expected >= 0 && size > expected - received) throw new IOException("Response exceeds Content-Length.");
                digest.update(buffer.asReadOnlyBuffer());
                while (buffer.hasRemaining()) file.write(buffer);
                received = Math.addExact(received, size);
            }
            progress.written(received);
            subscription.request(1);
        } catch (Exception error) { subscription.cancel(); completion.completeExceptionally(error); }
    }

    @Override public synchronized void onError(Throwable error) { completion.completeExceptionally(error); }
    @Override public synchronized void onComplete() { completion.complete(received); }

    synchronized void cancel() {
        if (subscription != null) subscription.cancel();
        completion.cancel(false);
    }

    /** Wait for any in-flight write before the owner closes the file. */
    synchronized void stop() { if (!completion.isDone()) cancel(); }
}
