package com.transferpilot.download;

import java.nio.file.Path;

/** A completed result always refers to verified bytes published at destination. */
public record DownloadResult(Status status, Path destination, long bytes, String sha256,
                             Error error, String message) {
    public enum Status { COMPLETED, PAUSED, CANCELLED, FAILED }
    public enum Error { NONE, CANCELLED, TIMEOUT, HTTP, REDIRECT, LENGTH, CHECKSUM, DESTINATION, IO, PERSISTENCE }
}
