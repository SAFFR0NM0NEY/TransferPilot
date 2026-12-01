package com.transferpilot.desktop;

import java.nio.file.Path;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** Path selection only. No directory probing, fallback, migration or state reset. */
public final class DesktopDataLocation {
    private DesktopDataLocation() { }
    public static Path resolve(List<String> args, Properties properties, Map<String,String> environment, Path applicationRoot) {
        boolean packaged = "windows-beta".equals(properties.getProperty("transferpilot.distribution"));
        String selected = properties.getProperty("transferpilot.dataDir");
        if (!args.isEmpty()) {
            if (args.size() != 2 || !args.getFirst().equals("--data-dir"))
                throw new IllegalArgumentException("Use --data-dir followed by one folder path. Existing data is never migrated automatically.");
            selected = args.get(1);
        }
        if (selected == null && packaged) {
            String local = environment.get("LOCALAPPDATA");
            if (local == null || local.isBlank() || !Path.of(local).isAbsolute())
                throw new IllegalArgumentException("The Windows local application-data location is unavailable. Select an explicit folder with --data-dir. No fallback store was opened.");
            return Path.of(local).resolve("TransferPilot").resolve("beta").toAbsolutePath().normalize();
        }
        if (selected == null) selected = ".transferpilot-data"; // Preserve the accepted development launch.
        if (selected.isBlank()) throw new IllegalArgumentException("The selected data folder is empty. No fallback store was opened.");
        try {
            Path path = Path.of(selected);
            Path resolved=(packaged && !path.isAbsolute() ? applicationRoot.resolve(path) : path).toAbsolutePath().normalize();
            if(packaged && (resolved.startsWith(applicationRoot.resolve("app")) || resolved.startsWith(applicationRoot.resolve("runtime"))))
                throw new IllegalArgumentException();
            return resolved;
        } catch (RuntimeException invalid) { throw new IllegalArgumentException("The selected data-folder path is invalid. No fallback store was opened."); }
    }
    /** Off the FX thread, before any store creation: also reject aliases into immutable bundle areas. */
    public static void validatePackagedTarget(Path data,Path applicationRoot) throws IOException {
        Path ancestor=data;
        while(ancestor!=null && !Files.exists(ancestor,LinkOption.NOFOLLOW_LINKS)) ancestor=ancestor.getParent();
        if(ancestor==null) throw new IOException("Data location has no accessible ancestor.");
        Path canonical=ancestor.toRealPath().resolve(ancestor.relativize(data)).normalize();
        Path image=applicationRoot.toRealPath();
        if(canonical.startsWith(image.resolve("app")) || canonical.startsWith(image.resolve("runtime")))
            throw new IOException("Bundled app/runtime files cannot be used for mutable application data.");
    }
}
