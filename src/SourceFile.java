import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.zip.CRC32;

record SourceFile(int id, Path path, long size, int chunkSize, int totalChunks, long crc32) {
    static SourceFile inspect(int id, Path path, int chunkSize, ByteBuffer buffer) throws IOException {
        try (FileChannel channel = FileChannel.open(path)) {
            long size = channel.size();
            int totalChunks = countChunks(path, size, chunkSize);
            long crc32 = fileChecksum(channel, path, size, buffer);
            return new SourceFile(id, path, size, chunkSize, totalChunks, crc32);
        }
    }

    private static int countChunks(Path path, long size, int chunkSize) {
        long chunks = size == 0 ? 0 : 1 + (size - 1) / chunkSize;
        if (chunks > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Increase the chunk size for " + path + " to fit its chunk count");
        }
        return (int) chunks;
    }

    private static long fileChecksum(FileChannel channel, Path path, long size, ByteBuffer buffer) throws IOException {
        CRC32 checksum = new CRC32();
        long bytesRead = 0;
        buffer.clear();

        while (channel.read(buffer) != -1) {
            buffer.flip();
            bytesRead += buffer.remaining();
            checksum.update(buffer);
            buffer.clear();
        }

        if (bytesRead != size) {
            throw new IOException("File size changed while scanning " + path);
        }
        return checksum.getValue();
    }

    // Leave the payload ready to send and return its CRC32
    long readChunk(FileChannel channel, int sequence, ByteBuffer buffer, CRC32 checksum) throws IOException {
        if (sequence < 0 || sequence >= totalChunks) {
            throw new IllegalArgumentException("Chunk number out of range for " + path + ": " + sequence);
        }

        // Use a long offset so chunks beyond 2 GiB still address the right bytes
        long offset = (long) sequence * chunkSize;
        int length = (int) Math.min(chunkSize, size - offset);
        buffer.clear();
        buffer.limit(length);

        while (buffer.hasRemaining()) {
            if (channel.read(buffer, offset + buffer.position()) == -1) {
                throw new EOFException("File ended while reading chunk " + sequence + " from " + path);
            }
        }

        buffer.flip();
        checksum.reset();
        checksum.update(buffer);
        buffer.rewind();
        return checksum.getValue();
    }
}
