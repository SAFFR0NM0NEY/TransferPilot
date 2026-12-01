package com.transferpilot.jobs;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

final class FileEvidence {
    private FileEvidence() { }

    static String createOwnershipLink(Path file) throws IOException {
        Path witness = Path.of(file + ".owner");
        Files.createLink(witness, file);
        return witness.toString();
    }

    static boolean owned(Path file, DownloadJob job) throws IOException {
        if (job.ownershipPath() == null) return false;
        Path witness = Path.of(job.ownershipPath());
        return Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)
                && Files.isRegularFile(witness, LinkOption.NOFOLLOW_LINKS) && Files.isSameFile(file, witness);
    }

    static boolean verified(Path file, DownloadJob job) throws IOException {
        if (job.verifiedBytes() == null || !owned(file, job) || Files.size(file) != job.verifiedBytes()) return false;
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (var channel = FileChannel.open(file, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
                ByteBuffer buffer = ByteBuffer.allocate(64 * 1024);
                while (channel.read(buffer) != -1) { buffer.flip(); digest.update(buffer); buffer.clear(); }
            }
            return HexFormat.of().formatHex(digest.digest()).equals(job.verifiedSha256()) && owned(file, job);
        } catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }

    static void removeOwnedStaging(DownloadJob job) throws IOException {
        if (job.stagingPath() == null) return;
        Path file = Path.of(job.stagingPath());
        if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) return;
        if (!owned(file, job)) throw new IOException("Staging identity changed; file preserved.");
        Files.delete(file);
        if (job.status() != JobStatus.COMPLETED) Files.delete(Path.of(job.ownershipPath()));
    }
}
