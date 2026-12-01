package com.transferpilot.filesystem;

/** Native handle evidence, never inferred from hashes or filenames. No native handles are persisted. */
public record WindowsFileIdentity(String volume, String fileId, String creationTime) {
    public WindowsFileIdentity {
        if (volume == null || !volume.matches("[0-9a-f]{1,16}") || fileId == null || !fileId.matches("[0-9a-f]{32}")
                || creationTime == null || !creationTime.matches("[0-9a-f]{1,16}"))
            throw new IllegalArgumentException("Invalid native file identity.");
    }
}
