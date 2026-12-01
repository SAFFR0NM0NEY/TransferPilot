# TransferPilot

TransferPilot is a Windows desktop download manager for users who need visible queue control, integrity checks and recoverable local transfer state. It demonstrates asynchronous JavaFX presentation, bounded background execution, durable checkpoints and defensive filesystem handling.

**Status:** local desktop beta; Maven version `0.1.0-SNAPSHOT`. This repository supplies source and Maven packaging, with no standalone installer or bundled runtime.

## Implemented functionality

- HTTP and HTTPS downloads to a new file in an existing destination folder.
- Dashboard, Transfers, History and Settings views; filename/status search and outcome filters.
- Persistent download queue with an explicit Start Queue action. Opening the desktop never starts dispatch automatically.
- Configurable concurrency of 1–4 downloads, progress, transfer speed, estimated completion time and durable-byte reporting.
- Pause, resume, cancel, retry and queue removal subject to each job's lifecycle and recovery state.
- SHA-256 calculation and optional comparison with a user-supplied expected checksum.
- Persistent history, recovery diagnostics and retained-storage inspection.
- Development CLI for direct downloads, history, recovery, retry, interactive pause/resume and a queue-progress demonstration.

This is a download application. Upload, FTP/SFTP, cloud-account integration, scheduling and distributed file synchronization are not implemented.

## Technology and architecture

Java 21, Maven, JavaFX Controls `21.0.9`, JNA `5.19.1` and Jackson Databind `2.20.1`. The verified build resolved Jackson Core `2.20.1` and Annotations `2.20`.

`TransferPilotApp` owns the JavaFX presentation. `SnapshotBridge` coalesces immutable progress updates onto the UI thread. `DownloadQueueService` coordinates dispatch, persisted claims and bounded worker execution; `QueueCommands` exposes asynchronous service commands. `PersistentDownloads` coordinates job lifecycle, publication and recovery. `DownloadEngine` handles direct streaming transfers, while `ResumableTransfer` handles validated partial continuation. The `filesystem` package uses JNA for Windows native file identity and guarded evidence release. Desktop and CLI share the application services.

## Transfer integrity and recovery

Responses stream into temporary files beside the destination. The engine validates supported HTTP responses, identity content encoding and declared response length, calculates SHA-256 and checks an expected digest when supplied. A new hard link publishes complete content without replacing an existing destination. Required checkpoints precede completion records; publication and post-commit cleanup are separate steps.

Resumable jobs save confirmed bytes, prefix hashes, remote metadata and native file identity. Continuation uses Range/If-Range with a strong ETag and validates the returned resource URI and Content-Range. Last-Modified alone is insufficient. Inconsistent metadata or an unsuitable response can restart the transfer from zero. Full-file verification precedes publication.

Versioned JSON journals track jobs, queue entries, resume state, optional ownership handoff and execution settings. A writer lock prevents concurrent writers to the same store. Atomic snapshot replacement and strict parsing reject unsupported or corrupt state rather than silently resetting it. Startup reconciles interrupted operations; ambiguous evidence can remain held for inspection. Recovery does not guarantee that every interrupted download can resume.

Optional ownership handoff permits guarded cleanup of retained evidence using Windows file identity. Without handoff, completed transfers can retain ownership witnesses. Do not delete evidence or lock files to bypass a recovery problem. Preserve the data directory and associated partial/witness files when investigating; back up while the application is stopped.

## Structure

```text
src/main/java/com/transferpilot/
  desktop/       JavaFX interface and development/packaged launchers
  cli/           Command-line entry points
  download/      HTTP streaming, cancellation, integrity and resume transport
  jobs/          Queue, persistence, recovery and progress snapshots
  filesystem/    Native Windows identity and guarded cleanup
src/main/resources/com/transferpilot/desktop/desktop.css
pom.xml                       Maven dependencies and JAR packaging
run-desktop.cmd               Windows development launcher
docs/PUBLICATION_REVIEW.md     Verification and publication inspection
```

## Requirements and launch

Use Windows x64, JDK 21 and Maven on PATH. Resumable transfers and native evidence handling require the default Windows filesystem on local NTFS; linked/reparse paths and network storage can be rejected. The destination parent must already exist and permit file creation and hard links. Initial Maven dependency resolution requires network access. No database server, account credentials or application environment variables are required.

```powershell
mvn -B -ntp package
mvn -ntp compile javafx:run
```

Alternatively run `run-desktop.cmd`. It uses Maven on PATH, with an optional per-user `Tools/apache-maven-3.10.1` fallback. The desktop development store defaults to `.transferpilot-data` in the working directory. Select an isolated store with:

```powershell
mvn -ntp '-Djavafx.args=--data-dir C:/TransferPilotEvaluation/state' compile javafx:run
```

The `transferpilot.dataDir` JVM property is also supported when supplied to the application JVM. Data is never migrated automatically. The packaged Windows launcher selects `%LOCALAPPDATA%/TransferPilot/beta` unless overridden; its presence does not constitute a supplied packaged distribution.

## CLI and distribution

Maven produces `target/transferpilot-0.1.0-SNAPSHOT.jar`, a shaded CLI JAR containing Jackson and JNA. JavaFX is deliberately excluded, so `java -jar` runs the CLI and is not a self-contained desktop launcher. Run the desktop through the Maven JavaFX plugin. Packaged desktop/CLI bootstrap classes exist for jpackage integration, but no jpackage configuration, image builder, installer or signed release is supplied.

For an authorized URL and a fictional evaluation destination in an existing folder:

```powershell
java -jar target/transferpilot-0.1.0-SNAPSHOT.jar --data-dir C:/TransferPilotEvaluation/state https://example.org/file.bin C:/TransferPilotEvaluation/file.bin
java -jar target/transferpilot-0.1.0-SNAPSHOT.jar --data-dir C:/TransferPilotEvaluation/state history
java -jar target/transferpilot-0.1.0-SNAPSHOT.jar --data-dir C:/TransferPilotEvaluation/state status JOB_ID
java -jar target/transferpilot-0.1.0-SNAPSHOT.jar --data-dir C:/TransferPilotEvaluation/state resume JOB_ID
```

Direct downloads optionally accept `SHA256|-` and `TIMEOUT_SECONDS` after the destination. `retry JOB_ID` applies to eligible legacy jobs; resumable jobs use `resume`. Other commands include `recover`, `evidence`, `interactive`, `interactive-resume` and `queue-progress`. Direct transfers default to a 300-second timeout and five redirects. CLI exit codes are 0 for successful operations, 1 for failed operations and 2 for invalid usage.

## Testing and verification

Run the existing Maven test lifecycle with `mvn -B -ntp test`, or include it through `mvn -B -ntp package`. No test sources or test framework dependency were present in the supplied workspace. On 1 December 2026, a fresh isolated build with JDK `21.0.12` and Maven `3.10.1` compiled 40 Java files and packaged successfully. Surefire reported **No tests to run: 0 passed, 0 failed, 0 skipped**.

Publication smoke checks passed for empty history, a checksum-verified synthetic download, checksum rejection, existing-destination preservation and queued synthetic download. All transfers used a loopback HTTP server and temporary synthetic files. These checks do not establish full recovery, pause/resume or desktop regression coverage. See the [publication review](docs/PUBLICATION_REVIEW.md).

No screenshots, prior test reports or standalone distribution were supplied. No mockups are presented as application evidence.

## Security and current limitations

- Local JSON stores include source URLs, absolute paths and recovery metadata and are not encrypted. URL query strings may contain secrets even though embedded URL credentials are rejected. Protect state, downloads and backups with operating-system permissions and disk protection.
- No application authentication, role controls, malware scanner or sandbox for downloaded content is implemented. A calculated digest establishes authenticity only when compared with a trusted expected digest. Downloads are not automatically executed.
- HTTP is allowed; prefer HTTPS. Redirects are bounded, and HTTPS-to-HTTP redirects are rejected. Do not use untrusted download URLs to reach sensitive local or network services.
- Required hard links, native identity checks and atomic metadata replacement restrict supported filesystems. Unsupported or ambiguous storage fails closed and can require manual investigation.
- Journals have size/count bounds, including 10,000 jobs and 1,000 waiting queue entries. Retained partial files and witnesses consume storage; removal from the queue does not imply deletion of downloaded content.
- There is no shipped automated regression suite. Fault-injection hooks in source are not test results. UI interaction, crash recovery, range resume and installer behavior were not exercised during publication preparation.
- `.gitignore` excludes conventional private state and build output; custom data directories and explicitly added files still require review.

## Author and rights

Developed by Jean ([SAFFR0NM0NEY](https://github.com/SAFFR0NM0NEY)). Copyright (c) 2026 Jean. All rights reserved.

TransferPilot is proprietary source published for portfolio review. No open-source licence or additional reuse, redistribution or commercial usage rights are granted. See [COPYRIGHT](COPYRIGHT) and [third-party notices](THIRD_PARTY_NOTICES.md). The owner confirmed publication rights for inherited Java code and CSS styling on 1 December 2026.
