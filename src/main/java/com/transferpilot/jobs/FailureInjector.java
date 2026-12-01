package com.transferpilot.jobs;

import java.io.IOException;

/** Deterministic I/O boundary injection used by tests; normal operation uses NONE. */
@FunctionalInterface
public interface FailureInjector {
    FailureInjector NONE = point -> { };
    enum Point { BEFORE_STATE_REPLACE, AFTER_STAGING_CHECKPOINT, AFTER_PREPARED_CHECKPOINT,
        AFTER_LINK_BEFORE_COMPLETION, AFTER_COMPLETION_BEFORE_CLEANUP,
        BEFORE_HANDOFF_REPLACE, AFTER_HANDOFF_COMMIT, BEFORE_EVIDENCE_RELEASE, AFTER_EVIDENCE_DISPOSITION,
        BEFORE_RESUME_REPLACE, AFTER_RESUME_CHECKPOINT, BEFORE_RESUME_VERIFICATION, BEFORE_QUEUE_REPLACE, AFTER_QUEUE_CLAIM, BEFORE_QUEUE_WORKER,
        AFTER_QUEUE_JOB_CREATED, BEFORE_QUEUE_TERMINATION, BEFORE_SETTINGS_REPLACE, AFTER_COMPLETION_BEFORE_HANDOFF }
    void check(Point point) throws IOException;
    /** Optional job context for deterministic parallel tests; existing single-point injectors remain compatible. */
    default void check(Point point, String jobId) throws IOException { check(point); }
}
