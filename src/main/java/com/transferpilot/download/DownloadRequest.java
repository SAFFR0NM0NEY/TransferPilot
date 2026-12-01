package com.transferpilot.download;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;

/** Immutable request. The destination's parent must already exist. */
public record DownloadRequest(URI source, Path destination, String expectedSha256,
                              Duration timeout, int maxRedirects) {
    public DownloadRequest {
        validateSource(source);
        Objects.requireNonNull(destination, "destination");
        destination = destination.toAbsolutePath().normalize();
        if (destination.getFileName() == null) throw new IllegalArgumentException("Destination must name a file.");
        if (expectedSha256 != null) {
            expectedSha256 = expectedSha256.trim().toLowerCase(Locale.ROOT);
            if (!expectedSha256.matches("[0-9a-f]{64}")) throw new IllegalArgumentException("Expected SHA-256 must contain 64 hexadecimal characters.");
        }
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero() || timeout.compareTo(Duration.ofDays(1)) > 0)
            throw new IllegalArgumentException("Timeout must be positive and at most one day.");
        if (maxRedirects < 0 || maxRedirects > 10) throw new IllegalArgumentException("Redirect limit must be 0–10.");
    }

    public DownloadRequest(URI source, Path destination) {
        this(source, destination, null, Duration.ofMinutes(5), 5);
    }

    public static void validateSource(URI uri) {
        Objects.requireNonNull(uri, "source");
        if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
                || uri.getHost() == null || uri.getRawUserInfo() != null || uri.getFragment() != null
                || uri.getPort() > 65535)
            throw new IllegalArgumentException("Use an HTTP(S) URL with a host, no credentials and no fragment.");
    }
}
