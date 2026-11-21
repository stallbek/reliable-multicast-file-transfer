import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.zip.CRC32;

final class InitialTransfer {
    private static final long ANNOUNCE_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(2);
    private static final long NANOS_PER_SECOND = TimeUnit.SECONDS.toNanos(1);
    private static final long DATA_BYTES_PER_SECOND = 4L * 1024 * 1024;
    private static final int MIN_DATA_CHARGE = 1024;
    private static final int DATA_BURST_BYTES = 16 * 1024;

    @FunctionalInterface
    interface PacketSink {
        void send(ByteBuffer packet) throws IOException;
    }

    private final List<SourceFile> files;
    private final UUID sessionId;
    private final PacketSink sink;
    private final ByteBuffer datagram = ByteBuffer.allocateDirect(Packets.MAX_DATAGRAM_BYTES);
    private final ByteBuffer payload;
    private final CRC32 checksum = new CRC32();

    private long nextAnnouncement;
    private long burstStartedAt;
    private int burstBytes;

    InitialTransfer(List<SourceFile> files, int chunkSize, UUID sessionId, PacketSink sink) {
        this.files = files;
        this.sessionId = sessionId;
        this.sink = sink;
        this.payload = ByteBuffer.allocateDirect(chunkSize);
    }

    void sendFiles() throws IOException, InterruptedException {
        announce(false);
        for (SourceFile file : files) {
            announceDuringTransferIfDue();
            sendFileInfo(file);
            sendFileChunks(file);
        }
        announce(true);
    }

    void keepAnnouncing() throws IOException, InterruptedException {
        while (true) {
            waitUntil(nextAnnouncement);
            announce(true);
        }
    }

    private void sendFileInfo(SourceFile file) throws IOException {
        String name = file.path().getFileName().toString();
        Packets.encode(datagram, new Packets.FileInfo(sessionId, file.id(), file.size(),
                file.chunkSize(), file.totalChunks(), file.crc32(), name));
        sink.send(datagram);
    }

    private void sendFileChunks(SourceFile file) throws IOException, InterruptedException {
        try (FileChannel channel = FileChannel.open(file.path())) {
            for (int sequence = 0; sequence < file.totalChunks(); sequence++) {
                announceDuringTransferIfDue();
                long crc32 = file.readChunk(channel, sequence, payload, checksum);
                Packets.encode(datagram, new Packets.Data(sessionId, file.id(), sequence,
                        file.totalChunks(), crc32, false, payload));
                sendPacedData();
            }
        }
    }

    private void announceDuringTransferIfDue() throws IOException {
        if (System.nanoTime() - nextAnnouncement >= 0) {
            announce(false);
        }
    }

    private void announce(boolean initialComplete) throws IOException {
        Packets.encode(datagram, new Packets.Announce(sessionId, files.size(), initialComplete));
        sink.send(datagram);
        nextAnnouncement = System.nanoTime() + ANNOUNCE_INTERVAL_NANOS;
    }

    private void sendPacedData() throws IOException, InterruptedException {
        if (burstBytes == 0) {
            burstStartedAt = System.nanoTime();
        }

        // Charge tiny datagrams at least 1 KiB to limit the packet rate
        burstBytes += Math.max(MIN_DATA_CHARGE, datagram.remaining());
        sink.send(datagram);
        if (burstBytes >= DATA_BURST_BYTES) {
            long burstNanos = burstBytes * NANOS_PER_SECOND / DATA_BYTES_PER_SECOND;
            waitUntil(burstStartedAt + burstNanos);
            burstBytes = 0;
        }
    }

    private static void waitUntil(long deadline) throws InterruptedException {
        while (true) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return;
            }
            LockSupport.parkNanos(remaining);
        }
    }
}
