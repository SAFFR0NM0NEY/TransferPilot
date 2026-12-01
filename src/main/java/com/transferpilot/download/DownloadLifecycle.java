package com.transferpilot.download;

import java.io.IOException;
import java.nio.file.Path;

/** Durable boundary callbacks, not progress callbacks. Failure stops further publication. */
public interface DownloadLifecycle {
    DownloadLifecycle NONE = new DownloadLifecycle() { };
    default void stagingCreated(Path staging) throws IOException { }
    default void prepared(Path destination, Path staging, long bytes, String sha256) throws IOException { }
    default void published(Path destination) throws IOException { }
    /** Persistent handoff owns cleanup through identity-bound native handles. */
    default boolean managesEvidence() { return false; }

    final class CheckpointException extends IOException {
        public CheckpointException(IOException cause) { super("Required persistent checkpoint failed.", cause); }
    }
}
