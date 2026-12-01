# Third-party components and provenance

TransferPilot's proprietary copyright does not replace third-party licences.
Dependencies are obtained through Maven; their source/binaries are not committed here.

| Component | Version | Upstream / licence family |
| --- | --- | --- |
| OpenJFX Controls, Graphics, Base | 21.0.9 | https://openjfx.io/ — GPL v2 with Classpath Exception; retain accompanying notices |
| JNA | 5.19.1 | https://github.com/java-native-access/jna — LGPL 2.1 or later / Apache 2.0 dual licence |
| Jackson Databind and Core | 2.20.1 | https://github.com/FasterXML/jackson — Apache 2.0 |
| Jackson Annotations | 2.20 | https://github.com/FasterXML/jackson-annotations — Apache 2.0 |

Consult each resolved artifact's licence and notice files for authoritative terms,
including bundled native or other third-party components. Maven plugins are build
tools with their own terms. The existing shade configuration appends
`META-INF/LICENSE` and `META-INF/NOTICE`; both entries were observed in the verified
CLI JAR. A future binary or bundled-runtime distribution needs its own complete
licence/notice inventory. No third-party notices were removed.

The supplied tree contains Java source and one CSS resource, with no external icon,
font, image or copied asset bundle and no explicit third-party source attribution.
This inspection cannot independently establish authorship or publication rights for
inherited Java/CSS code. The owner confirmed those publication rights on
1 December 2026. Third-party dependency terms remain applicable.
