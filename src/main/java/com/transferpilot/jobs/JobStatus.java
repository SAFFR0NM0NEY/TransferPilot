package com.transferpilot.jobs;

public enum JobStatus {
    CREATED, DOWNLOADING, PAUSE_REQUESTED, PAUSED, RESUME_REQUESTED, VERIFYING,
    PUBLISHING, COMPLETED, INTERRUPTED, FAILED, CANCELLED, CONFLICT;

    void requireTransition(JobStatus next) {
        boolean allowed = next == this || switch (this) {
            case CREATED -> next == DOWNLOADING || next == INTERRUPTED || next == CONFLICT;
            case DOWNLOADING -> next == PUBLISHING || next == VERIFYING || next == PAUSE_REQUESTED || next == FAILED || next == CANCELLED || next == INTERRUPTED || next == CONFLICT;
            case PAUSE_REQUESTED -> next == PAUSED || next == CANCELLED || next == INTERRUPTED || next == FAILED;
            case PAUSED -> next == RESUME_REQUESTED || next == INTERRUPTED || next == CONFLICT;
            case RESUME_REQUESTED -> next == DOWNLOADING || next == INTERRUPTED || next == FAILED || next == CANCELLED;
            case VERIFYING -> next == PAUSE_REQUESTED || next == PUBLISHING || next == FAILED || next == CANCELLED || next == INTERRUPTED || next == CONFLICT;
            case PUBLISHING -> next == COMPLETED || next == INTERRUPTED || next == CONFLICT;
            case COMPLETED -> next == CONFLICT;
            case INTERRUPTED, FAILED, CANCELLED -> next == DOWNLOADING || next == RESUME_REQUESTED || next == CONFLICT;
            case CONFLICT -> false;
        };
        if (!allowed) throw new IllegalStateException("Invalid lifecycle transition: " + this + " -> " + next);
    }
}
