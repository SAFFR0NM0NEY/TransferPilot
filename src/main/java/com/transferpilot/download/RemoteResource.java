package com.transferpilot.download;

import java.net.URI;

public record RemoteResource(String effectiveUri, String strongEtag, String lastModified, Long totalLength) {
    public RemoteResource {
        DownloadRequest.validateSource(URI.create(effectiveUri));
        if (strongEtag != null && !isStrongEtag(strongEtag)) throw new IllegalArgumentException("Invalid strong ETag.");
        if (lastModified != null && (lastModified.length() > 128 || lastModified.contains("\r") || lastModified.contains("\n")))
            throw new IllegalArgumentException("Invalid Last-Modified metadata.");
        if (totalLength != null && totalLength < 0) throw new IllegalArgumentException("Invalid total length.");
    }
    public static boolean isStrongEtag(String value) {
        return value != null && value.length() <= 1024 && value.matches("\"[\\x21\\x23-\\x7e\\x80-\\xff]*\"");
    }
}
