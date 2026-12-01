package com.transferpilot.desktop;

/** jpackage entry point. Only the packaged desktop opts into the Windows per-user data policy. */
public final class PackagedLauncher {
    private PackagedLauncher() { }
    public static void main(String[] args) {
        System.setProperty("transferpilot.distribution", "windows-beta");
        try { args=WindowsLauncherArguments.current(); }
        catch(Throwable unavailable) { System.setProperty("transferpilot.startupError","arguments"); args=new String[0]; }
        javafx.application.Application.launch(TransferPilotApp.class, args);
    }
}
