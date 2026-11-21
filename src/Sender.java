import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

public final class Sender {
    private static final String MULTICAST_GROUP = "239.0.0.1";
    private static final int MULTICAST_PORT = 5000;
    private static final int DEFAULT_CHUNK_SIZE = 1024;
    private static final int FILE_SCAN_BUFFER_BYTES = 64 * 1024;
    private static final String USAGE = "Usage: java -cp build Sender [-c bytes] [--interface name] [--] file...";

    private record Options(int chunkSize, String interfaceName, List<Path> files) {}

    public static void main(String[] args) {
        try {
            Options options = parseArguments(args);
            validateFiles(options.files());
            List<SourceFile> files = inspectFiles(options);
            printInputs(options, files);
            multicast(options, files);
        } catch (IllegalArgumentException error) {
            System.err.println(error.getMessage());
            System.err.println(USAGE);
            System.exit(2);
        } catch (IOException error) {
            System.err.println(error.getMessage());
            System.exit(1);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    private static Options parseArguments(String[] args) {
        int chunkSize = DEFAULT_CHUNK_SIZE;
        String interfaceName = null;
        List<Path> files = new ArrayList<>();
        boolean readOptions = true;

        for (int index = 0; index < args.length; index++) {
            String argument = args[index];
            if (!readOptions || !argument.startsWith("-")) {
                files.add(Path.of(argument));
                continue;
            }

            switch (argument) {
                case "-c" -> chunkSize = parseChunkSize(requireValue(args, ++index, argument));
                case "--interface" -> {
                    interfaceName = requireValue(args, ++index, argument);
                    if (interfaceName.isBlank() || interfaceName.startsWith("-")) {
                        throw new IllegalArgumentException("Expected an interface name after --interface");
                    }
                }
                case "--" -> readOptions = false;
                default -> throw new IllegalArgumentException("Unknown option: " + argument);
            }
        }

        if (files.isEmpty()) {
            throw new IllegalArgumentException("Provide at least one file");
        }
        return new Options(chunkSize, interfaceName, List.copyOf(files));
    }

    private static String requireValue(String[] args, int index, String option) {
        if (index == args.length) {
            throw new IllegalArgumentException("Missing value for " + option);
        }
        return args[index];
    }

    private static int parseChunkSize(String value) {
        int chunkSize;
        try {
            chunkSize = Integer.parseInt(value);
        } catch (NumberFormatException error) {
            throw invalidChunkSize(value);
        }
        if (chunkSize < 1 || chunkSize > Packets.MAX_CHUNK_SIZE) {
            throw invalidChunkSize(value);
        }
        return chunkSize;
    }

    private static IllegalArgumentException invalidChunkSize(String value) {
        return new IllegalArgumentException(
                "Chunk size must be between 1 and " + Packets.MAX_CHUNK_SIZE + " bytes: " + value);
    }

    private static void validateFiles(List<Path> files) {
        Set<String> names = new HashSet<>();
        for (Path file : files) {
            if (!Files.isRegularFile(file)) {
                throw new IllegalArgumentException("Missing or not a regular file: " + file);
            }
            if (!Files.isReadable(file)) {
                throw new IllegalArgumentException("Cannot read file: " + file);
            }

            // Receivers save files using their basenames
            String name = file.getFileName().toString();
            if (!names.add(name)) {
                throw new IllegalArgumentException("Duplicate file name: " + name);
            }
        }
    }

    private static List<SourceFile> inspectFiles(Options options) throws IOException {
        List<SourceFile> files = new ArrayList<>(options.files().size());
        ByteBuffer buffer = ByteBuffer.allocate(FILE_SCAN_BUFFER_BYTES);
        for (Path path : options.files()) {
            int fileId = files.size();
            files.add(SourceFile.inspect(fileId, path, options.chunkSize(), buffer));
        }
        return files;
    }

    private static void printInputs(Options options, List<SourceFile> files) {
        System.out.printf("Validated %d file(s), chunk size %d bytes%n", files.size(), options.chunkSize());
        if (options.interfaceName() != null) {
            System.out.println("Requested interface: " + options.interfaceName());
        }
        for (SourceFile file : files) {
            System.out.printf("  %s (ID %d): %d bytes, %d chunk(s), CRC32 %08x%n",
                    file.path(), file.id(), file.size(), file.totalChunks(), file.crc32());
        }
    }

    private static void multicast(Options options, List<SourceFile> files) throws IOException, InterruptedException {
        UUID sessionId = UUID.randomUUID();
        try (MulticastTransport transport = MulticastTransport.open(
                MULTICAST_GROUP, MULTICAST_PORT, 0, options.interfaceName())) {
            transport.bindUnicast();
            InitialTransfer transfer = new InitialTransfer(
                    files, options.chunkSize(), sessionId, transport::send, transport::pollReceive);
            System.out.printf("Sending session %s to %s:%d%n", sessionId, MULTICAST_GROUP, MULTICAST_PORT);
            transfer.sendFiles();
            System.out.println("Initial pass complete. Serving file info requests until stopped.");
            transfer.serveRequests();
        }
    }
}
