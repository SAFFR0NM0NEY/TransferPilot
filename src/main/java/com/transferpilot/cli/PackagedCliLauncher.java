package com.transferpilot.cli;

import com.transferpilot.desktop.DesktopDataLocation;
import com.transferpilot.desktop.WindowsLauncherArguments;
import java.nio.file.Path;
import java.util.List;

/** Separate console launcher in the application image; original CLI/JAR defaults remain unchanged. */
public final class PackagedCliLauncher {
    private PackagedCliLauncher() { }
    public static void main(String[] args) {
        try {
            System.setProperty("transferpilot.distribution", "windows-beta");
            args=WindowsLauncherArguments.current();
            Path jar = Path.of(PackagedCliLauncher.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            boolean explicit = args.length >= 2 && args[0].equals("--data-dir");
            Path data = DesktopDataLocation.resolve(explicit ? List.of(args[0],args[1]) : List.of(),
                    System.getProperties(),System.getenv(),jar.getParent().getParent());
            DesktopDataLocation.validatePackagedTarget(data,jar.getParent().getParent());
            System.setProperty("transferpilot.dataDir",data.toString());
            if (explicit) { args = args.clone(); args[1] = data.toString(); }
            TransferPilotCli.main(args);
        } catch (Throwable invalid) {
            System.err.println("TransferPilot cannot read startup options or select its data folder. Check writable temporary storage and LOCALAPPDATA, or supply --data-dir PATH. No fallback history was opened.");
            System.exit(2);
        }
    }
}
