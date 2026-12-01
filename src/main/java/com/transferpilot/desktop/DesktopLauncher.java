package com.transferpilot.desktop;

/** Separate development entry point; the shaded JAR retains the original CLI manifest. */
public final class DesktopLauncher {
    private DesktopLauncher() { }
    public static void main(String[] args) { javafx.application.Application.launch(TransferPilotApp.class, args); }
}
