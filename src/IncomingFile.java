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

// One file being received: which chunks have arrived, and the partial file they are written into
public final class IncomingFile implements Closeable {
    // Chunks are written here until the whole file is verified
    private static final String PART_SUFFIX = ".part";

    private final Packets.FileInfo info; // name, size, chunk size, totalChunks, CRC32 from the sender
    private final Path partPath; // e.g. received_files/receiver1/illustration.jpeg.part
    private final FileChannel channel; // the open file we write chunks into

    // Bit i is set once chunk i has been written to disk
    private final BitSet received; 
    private int receivedCount; // how many bits are set
    private int originalCount; // chunks that arrived in the first pass
    private int repairedCount; // chunks that arrived as repairs
    private final BitSet dropped; // chunks thrown away by --drop

    private IncomingFile(Packets.FileInfo info, Path partPath, FileChannel channel) {
        this.info = info;
        this.partPath = partPath;
        this.channel = channel;
        this.received = new BitSet(info.totalChunks());
        this.dropped = new BitSet(info.totalChunks());
    }

    // Create (or overwrite) the partial file for this FileInfo inside the given folder
    static IncomingFile open(Packets.FileInfo info, Path folder) throws IOException {
        Files.createDirectories(folder);
        Path partPath = folder.resolve(info.name() + PART_SUFFIX);

        // Start from an empty file: leftovers from a crashed run cannot be trusted
        FileChannel channel = FileChannel.open(partPath, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.READ, StandardOpenOption.WRITE);
        return new IncomingFile(info, partPath, channel);
    }

    Packets.FileInfo info() {
        return info;
    }

    boolean has(int sequence) {
        return received.get(sequence);
    }

    // Every chunk is chunkSize bytes except possibly the last one
    int expectedLength(int sequence) {
        long offset = (long) sequence * info.chunkSize();
        return (int) Math.min(info.chunkSize(), info.size() - offset);
    }

    // Write the payload at the chunk's byte offset and mark the chunk as received
    void write(int sequence, ByteBuffer payload, boolean repair) throws IOException {
        long offset = (long) sequence * info.chunkSize();

        // Work on a duplicate so the caller's buffer position is left alone
        ByteBuffer bytes = payload.duplicate();
        int start = bytes.position();

        // A positional write may take more than one call, so keep going until every byte is out
        while (bytes.hasRemaining()) {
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

    @Override
    public void close() throws IOException {
        channel.close();
    }
}