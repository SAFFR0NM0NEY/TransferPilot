package com.transferpilot.desktop;

import com.sun.jna.*;
import com.sun.jna.ptr.IntByReference;
import com.sun.jna.win32.StdCallLibrary;

/** Startup-only UTF-16 argument reader. jpackage/JLI can otherwise transliterate Windows argv. */
public final class WindowsLauncherArguments {
    private WindowsLauncherArguments() { }
    private interface Kernel extends StdCallLibrary {
        Pointer GetCommandLineW(); Pointer LocalFree(Pointer memory);
    }
    private interface Shell extends StdCallLibrary {
        Pointer CommandLineToArgvW(WString commandLine,IntByReference count);
    }
    private static final Kernel KERNEL=Native.load("kernel32",Kernel.class);
    private static final Shell SHELL=Native.load("shell32",Shell.class);
    public static String[] current() {
        Pointer command=KERNEL.GetCommandLineW();
        if(command==null)throw new IllegalStateException("Windows startup arguments are unavailable.");
        return parse(command.getWideString(0));
    }
    static String[] parse(String command) {
        IntByReference count=new IntByReference();Pointer argv=SHELL.CommandLineToArgvW(new WString(command),count);
        if(argv==null)throw new IllegalStateException("Windows startup arguments cannot be decoded.");
        try {
            if(count.getValue()<1)throw new IllegalStateException("Windows executable argument is missing.");
            String[] args=new String[count.getValue()-1];
            for(int i=1;i<count.getValue();i++)args[i-1]=argv.getPointer((long)i*Native.POINTER_SIZE).getWideString(0);
            return args;
        } finally { KERNEL.LocalFree(argv); }
    }
}
