# Publication review â€” 1 December 2026

## Scope and preservation

The supplied workspace contained 40 Java source files, one CSS resource, a Maven
POM, a Windows launcher, existing compiled output and `.transferpilot-data`.
There was no Git repository, history or remote, no documentation, screenshots,
test sources, test reports, installer or distribution script. No development
milestones were reopened and no application code, dependencies or UI were changed.
Original runtime records and target output were preserved in place. Verification
used a fresh source/POM copy in an external temporary directory.

## Verification evidence

- Environment: Windows x64, Eclipse Adoptium JDK 21.0.12, Maven 3.10.1.
- `mvn -B -ntp package`: exit 0, BUILD SUCCESS, 40 source files compiled.
- Surefire 3.6.1: No tests to run. Exact suite counts: **0 passed, 0 failed,
  0 skipped**. No automated test sources were supplied; this is not regression
  certification. Existing fault-injection interfaces were retained.
- Shaded JAR contained the CLI entry point, desktop CSS, META-INF/LICENSE and
  META-INF/NOTICE. OpenJFX artifacts were excluded as configured. The only shade
  warning concerned overlapping dependency manifests.
- Empty-history CLI smoke check: exit 0 in a new isolated store.
- Loopback HTTP smoke checks: verified download exit 0 with exact payload match;
  wrong expected checksum exit 1 with no final destination; existing destination
  exit 1 with original synthetic bytes unchanged; queue-progress download exit 0
  with exact payload match. Payload: a fictional 44-byte fixture line repeated
  2,048 times. No genuine user files or external download services were used.
- Desktop interaction, pause/resume, crash recovery, native cleanup fault cases,
  installer creation and signing were not tested during this publication review.
- Sanitized Maven output is retained in `build-verification.log.txt`; only the
  temporary build path and whitespace were normalized. Original local output
  and temporary smoke tooling remain outside the publication tree.

## Confidentiality and provenance inspection

The proposed source/documentation tree was inventoried and scanned for credential
patterns, private keys, personal paths, contact information, URLs and academic/RPL
material. No embedded credentials, private keys, confidential submission files,
transfer records or identifiable demonstration data were found in that tree.
The sample UI URL uses example.org. The launcher uses a generic USERPROFILE-based
optional Maven lookup, not an embedded personal path.

Excluded and preserved locally: `.transferpilot-data` (including JSON records and
writer lock), `target`, compiled classes, build artifacts and synthetic verification
state. Conventional downloads, logs, partials/witnesses, credentials, certificates,
local environment files and editor metadata are ignored. No legitimate fixture or
resource was removed. Custom runtime directories still require manual review.

There was no pre-existing Git history to publish or rewrite. A new `main` repository
contains only the reviewed publication snapshot. No private historical material is
included. The no-reuse proprietary approach follows the published FolioScope
README; COPYRIGHT preserves proprietary rights without adding an open-source licence.

No attributed third-party Java/CSS source or external artwork was found. Authorship
and rights cannot be independently established from an unattributed source tree.
**The owner confirmed publication rights for inherited Java/CSS on 1 December 2026
and explicitly approved creation and publication of the public repository.**
Dependencies retain their own terms; see THIRD_PARTY_NOTICES.md. Inspection is not
a dependency vulnerability audit or a legal ownership determination.

## GitHub preparation

Authenticated connected GitHub account: `SAFFR0NM0NEY`.
The account's complete accessible repository listing included CaseDesk, ClassWeave
and FolioScope, and no TransferPilot repository. An exact repository search returned
GitHub's missing/inaccessible-resource validation response, consistent with absence.
Availability must be rechecked when creating the repository.

- Proposed name: `TransferPilot`; visibility: public; default branch: `main`.
- Description: Windows JavaFX download manager with persistent queues, SHA-256 integrity verification and checkpoint-based recovery.
- Topics: `java`, `javafx`, `maven`, `windows`, `download-manager`, `sha256`,
  `file-integrity`, `desktop-application`, `portfolio`.
- No remote repository was created or pushed during initial preparation. The owner
  subsequently explicitly approved public creation and publication on 1 December 2026.

Current limitations are documented in README.md. Missing screenshots, absent test
sources and unverified desktop/recovery workflows are disclosed; no functionality
or historic verification results have been invented.

