package com.transferpilot.filesystem;

import com.sun.jna.*;
import com.sun.jna.win32.StdCallLibrary;
import java.io.IOException;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/** Small fail-closed Windows/local-NTFS adapter. No path-based delete fallback. */
public final class WindowsWitnessCleanup {
    public enum Outcome { RELEASED, ABSENT, CONFLICT, RETAINED, UNSUPPORTED }
    public record Result(Outcome outcome, String diagnostic) { }
    public enum Boundary { VALIDATED, DELETE_REQUESTED }
    @FunctionalInterface public interface Hook { void at(Boundary boundary, Path path) throws IOException; }
    private final Hook hook;
    public WindowsWitnessCleanup() { this((boundary, path) -> { }); }
    public WindowsWitnessCleanup(Hook hook) { this.hook = java.util.Objects.requireNonNull(hook); }

    public WindowsFileIdentity capture(Path file) throws IOException {
        return inspect(file).identity();
    }
    public record Inspection(WindowsFileIdentity identity, long logicalBytes) { }
    /** Keep the approved no-delete-sharing identity pin alive during managed partial I/O. */
    public AutoCloseable guard(Path file, WindowsFileIdentity expected) throws IOException {
        requirePlatform(file);
        PinnedPath pinned = new PinnedPath(file, false);
        try {
            if (!identity(pinned.leaf()).equals(expected)) throw new IOException("Managed partial identity changed.");
            return pinned;
        } catch (IOException | RuntimeException | LinkageError error) { pinned.close(); throw error; }
    }
    public Inspection inspect(Path file) throws IOException {
        requirePlatform(file);
        try (var pinned = new PinnedPath(file, false); var standard = info(pinned.leaf(), 1, 24)) {
            return new Inspection(identity(pinned.leaf()), standard.getLong(8));
        }
        catch (LinkageError error) { throw new IOException("Windows native identity is unavailable.", error); }
    }

    public Result release(Path file, WindowsFileIdentity expected) {
        if (expected == null) return new Result(Outcome.CONFLICT, "No recorded native identity; evidence retained.");
        try {
            requirePlatform(file);
            try (var pinned = new PinnedPath(file, true)) {
                if (!expected.equals(identity(pinned.leaf())))
                    return new Result(Outcome.CONFLICT, "Native identity differs; entry retained.");
                hook.at(Boundary.VALIDATED, file);
                try (var flags = new Memory(4)) {
                    flags.setInt(0, 3); // FILE_DISPOSITION_DELETE | FILE_DISPOSITION_POSIX_SEMANTICS
                    if (Win.API.SetFileInformationByHandle(pinned.leaf(), 21, flags, 4) == 0)
                        throw failure("FileDispositionInfoEx");
                }
                hook.at(Boundary.DELETE_REQUESTED, file);
            }
            return new Result(Outcome.RELEASED, "Verified managed link released through its pinned handle.");
        } catch (NativeFailure error) {
            return new Result(error.code == 2 || error.code == 3 ? Outcome.ABSENT : Outcome.RETAINED,
                    "Native cleanup status=" + error.code + "; no pathname fallback.");
        } catch (UnsupportedOperationException | LinkageError error) {
            return new Result(Outcome.UNSUPPORTED, "Cleanup unsupported; evidence retained.");
        } catch (IOException error) {
            return new Result(Outcome.RETAINED, "Cleanup could not finish; re-inspection required.");
        }
    }

    private static void requirePlatform(Path file) {
        if (!Platform.isWindows() || file.getFileSystem() != FileSystems.getDefault())
            throw new UnsupportedOperationException("Windows default filesystem required.");
        Path absolute = file.toAbsolutePath().normalize();
        if (absolute.getRoot() == null || absolute.getRoot().toString().startsWith("\\\\"))
            throw new UnsupportedOperationException("Remote paths are not eligible.");
    }

    private interface Win extends StdCallLibrary {
        Win API = Native.load("kernel32", Win.class);
        Pointer CreateFileW(WString path, int access, int sharing, Pointer security, int creation, int flags, Pointer template);
        int GetFileInformationByHandleEx(Pointer handle, int infoClass, Pointer buffer, int size);
        int SetFileInformationByHandle(Pointer handle, int infoClass, Pointer buffer, int size);
        int GetVolumeInformationByHandleW(Pointer handle, char[] name, int nameSize, Pointer serial, Pointer component,
                Pointer flags, char[] filesystem, int filesystemSize);
        int GetDriveTypeW(WString root);
        int CloseHandle(Pointer handle);
    }

    /** Pin every path ancestor against rename/delete; reject all reparse points, including parents. */
    private static final class PinnedPath implements AutoCloseable {
        private final List<Pointer> handles = new ArrayList<>();
        PinnedPath(Path file, boolean deletion) throws IOException {
            Path full = file.toAbsolutePath().normalize();
            int drive = Win.API.GetDriveTypeW(new WString(full.getRoot().toString()));
            if (drive != 2 && drive != 3) throw new UnsupportedOperationException("Local fixed/removable volume required.");
            try {
                Path current = full.getRoot();
                open(current, false, true);
                for (int i = 0; i < full.getNameCount(); i++) {
                    current = current.resolve(full.getName(i));
                    boolean directory = i < full.getNameCount() - 1;
                    open(current, !directory && deletion, directory);
                }
                char[] filesystem = new char[64];
                if (Win.API.GetVolumeInformationByHandleW(leaf(), null, 0, null, null, null, filesystem, filesystem.length) == 0)
                    throw failure("GetVolumeInformationByHandleW");
                if (!Native.toString(filesystem).equalsIgnoreCase("NTFS"))
                    throw new UnsupportedOperationException("Only local NTFS is certified for release.");
            } catch (IOException | RuntimeException | LinkageError error) { close(); throw error; }
        }
        private void open(Path path, boolean deletion, boolean directory) throws IOException {
            String nativePath = "\\\\?\\" + path;
            Pointer handle = Win.API.CreateFileW(new WString(nativePath), 0x80 | (deletion ? 0x10000 : 0),
                    3, null, 3, 0x00200000 | (directory ? 0x02000000 : 0), null);
            if (handle == null || Pointer.nativeValue(handle) == -1) throw failure("CreateFileW");
            handles.add(handle);
            try (var attributes = info(handle, 9, 8)) {
                int bits = attributes.getInt(0);
                if ((bits & 0x400) != 0 || ((bits & 0x10) != 0) != directory)
                    throw new IOException("Reparse point or unexpected file type; evidence retained.");
            }
        }
        Pointer leaf() { return handles.getLast(); }
        @Override public void close() throws IOException {
            IOException failure = null;
            for (int i = handles.size() - 1; i >= 0; i--)
                if (Win.API.CloseHandle(handles.get(i)) == 0) failure = failure("CloseHandle");
            handles.clear();
            if (failure != null) throw failure;
        }
    }
    private static WindowsFileIdentity identity(Pointer handle) throws IOException {
        try (var id = info(handle, 18, 24); var basic = info(handle, 0, 40)) {
            return new WindowsFileIdentity(Long.toUnsignedString(id.getLong(0), 16),
                    HexFormat.of().formatHex(id.getByteArray(8, 16)), Long.toUnsignedString(basic.getLong(0), 16));
        }
    }
    private static Memory info(Pointer handle, int type, int size) throws IOException {
        Memory value = new Memory(size); value.clear();
        if (Win.API.GetFileInformationByHandleEx(handle, type, value, size) == 0) {
            NativeFailure error = failure("GetFileInformationByHandleEx"); value.close(); throw error;
        }
        return value;
    }
    private static NativeFailure failure(String operation) { return new NativeFailure(operation, Native.getLastError()); }
    private static final class NativeFailure extends IOException {
        final int code;
        NativeFailure(String operation, int code) { super(operation + " status=" + code); this.code = code; }
    }
}
