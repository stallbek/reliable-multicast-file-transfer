import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.zip.CRC32;

// One file being received: which chunks have arrived, and the partial file they are written into
public final class IncomingFile implements Closeable {
    // Chunks are written here until the whole file is verified
    private static final String PART_SUFFIX = ".part";

    // Read size (64K) when checksumming the finished file
    private static final int VERIFY_BUFFER_BYTES = 64 * 1024;

    // Checksums of the reassembled file: CRC32 to compare with the sender, SHA-256 to show in the integrity test
    record Checksums(long crc32, String sha256) {}

    private final Packets.FileInfo info; // name, size, chunk size, totalChunks, CRC32 from the sender
    private final Path partPath; // e.g. received_files/receiver1.parts/illustration.jpeg.part
    private final Path finalPath; // e.g. received_files/receiver1/illustration.jpeg
    private final FileChannel channel; // the open file we write chunks into
    

    // Bit i is set once chunk i has been written to disk
    private final BitSet received; 
    private int receivedCount; // how many bits are set
    private int originalCount; // chunks that arrived in the first pass
    private int repairedCount; // chunks that arrived as repairs
    private final BitSet dropped; // chunks thrown away by --drop
    private boolean saved; // true once the file passed its checksum and was renamed

    private IncomingFile(Packets.FileInfo info, Path partPath, Path finalPath, FileChannel channel) {
        this.info = info;
        this.partPath = partPath;
        this.finalPath = finalPath;
        this.channel = channel;
        this.received = new BitSet(info.totalChunks()); // bit i is 1 once chunk i is safely on disk
        this.dropped = new BitSet(info.totalChunks()); // bit i is 1 if --drop threw chunk i away (only used to log)
    }

    // Keep temporary paths separate from published filenames
    // creating the partial file
    static IncomingFile open(Packets.FileInfo info, Path folder) throws IOException {
        Files.createDirectories(folder);
        Path partFolder = folder.resolveSibling(folder.getFileName() + ".parts");
        Files.createDirectories(partFolder);
        Path partPath = partFolder.resolve(info.name() + PART_SUFFIX);

        // Start from an empty file: leftovers from a crashed run cannot be trusted
        FileChannel channel = FileChannel.open(partPath, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.READ, StandardOpenOption.WRITE);
        return new IncomingFile(info, partPath, folder.resolve(info.name()), channel);
    }

    Packets.FileInfo info() {
        return info;
    }

    boolean has(int sequence) { // is this chunk already on disk?
        return received.get(sequence); // (how duplicates are spotted)
    }

    // Every chunk is chunkSize bytes except possibly the last one
    int expectedLength(int sequence) { // ReceiverSession uses this to reject a chunk with wrong length
        long offset = (long) sequence * info.chunkSize(); // long prevent overflowing on large files
        return (int) Math.min(info.chunkSize(), info.size() - offset);
    }

    // Write the payload at the chunk's byte offset and mark the chunk as received
    void write(int sequence, ByteBuffer payload, boolean repair) throws IOException {
        // where this chunk belongs in the file
        long offset = (long) sequence * info.chunkSize();

        // Work on a duplicate so the caller's buffer position is left alone
        ByteBuffer bytes = payload.duplicate();
        int start = bytes.position();

        // A positional write may take more than one call, so keep going until every byte is out
        while (bytes.hasRemaining()) {
            // writes at that exact byte offset, no matter what was written before
            channel.write(bytes, offset + (bytes.position() - start));
        }

        received.set(sequence);
        receivedCount++;
        if (repair) {
            repairedCount++;
        } else {
            originalCount++;
        }
    }

    // remember which chunks --drop discarded
    void markDropped(int sequence) {
        dropped.set(sequence); 
    }

    boolean wasDropped(int sequence) {
        return dropped.get(sequence);
    }

    // Missing chunks as half-open [start, end) ranges, which is the shape RequestRepair expects
    List<int[]> missingRanges(int maxRanges) {
        List<int[]> ranges = new ArrayList<>();
        int total = info.totalChunks();
        int start = received.nextClearBit(0);
        while (start < total && ranges.size() < maxRanges) {
            // The range ends at the next chunk we do have, or at the end of the file
            int end = received.nextSetBit(start);
            if (end == -1 || end > total) {
                end = total;
            }
            ranges.add(new int[] {start, end});
            start = received.nextClearBit(end);
        }
        return ranges;
    }

    int receivedCount() {
        return receivedCount;
    }

    int originalCount() {
        return originalCount;
    }

    int repairedCount() {
        return repairedCount;
    }

    int missingCount() {
        return info.totalChunks() - receivedCount;
    }

    boolean isComplete() {
        return receivedCount == info.totalChunks();
    }

    Path partPath() {
        return partPath;
    }
    
    Path finalPath() {
        return finalPath;
    }

    boolean isSaved() {
        return saved;
    }

    // Read the whole partial file back from disk and checksum exactly what was written
    Checksums computeChecksums() throws IOException {
        CRC32 crc32 = new CRC32();
        MessageDigest sha256 = newSha256();
        // reads the file back from disk 64 KB at a time
        ByteBuffer buffer = ByteBuffer.allocate(VERIFY_BUFFER_BYTES);
        long position = 0;
        while (position < info.size()) {
            buffer.clear(); // gets the buffer ready to fill
            int read = channel.read(buffer, position);
            if (read == -1) {
                throw new IOException("Partial file is shorter than expected: " + partPath);
            }
            buffer.flip(); // gets it ready to read from
            crc32.update(buffer.duplicate());
            sha256.update(buffer);
            position += read;
        }
        return new Checksums(crc32.getValue(), HexFormat.of().formatHex(sha256.digest()));
    }

    // The file passed its checksum: close it and give it its real name
    void save() throws IOException {
        // Windows cannot rename a file that is still open
        channel.close();
        Files.move(partPath, finalPath, StandardCopyOption.REPLACE_EXISTING);
        saved = true;
    }

    // The file failed its checksum: throw away everything so every chunk is requested again
    void restart() throws IOException {
        channel.truncate(0);
        received.clear();
        dropped.clear();
        receivedCount = 0;
        originalCount = 0;
        repairedCount = 0;
    }

    private static MessageDigest newSha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException error) {
            // Every Java runtime is required to support SHA-256
            throw new IllegalStateException(error);
        }
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
