import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.List;
import java.util.Locale;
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
    private static final int MAX_REQUESTS_PER_BATCH = 32;
    private static final long REPAIR_COLLECTION_NANOS = TimeUnit.MILLISECONDS.toNanos(20);

    @FunctionalInterface
    interface PacketSink {
        void send(ByteBuffer packet) throws IOException;
    }

    @FunctionalInterface
    interface PacketSource {
        SocketAddress receive(ByteBuffer packet, long timeoutMillis) throws IOException;
    }

    private final List<SourceFile> files;
    private final UUID sessionId;
    private final PacketSink sink;
    private final PacketSource source;
    private final ByteBuffer datagram = ByteBuffer.allocateDirect(Packets.MAX_DATAGRAM_BYTES);
    private final ByteBuffer request = ByteBuffer.allocateDirect(Packets.MAX_DATAGRAM_BYTES);
    private final ByteBuffer payload;
    private final CRC32 checksum = new CRC32();
    private final PendingRepairs repairs = new PendingRepairs();

    private long nextAnnouncement;
    private long repairReadyAt;
    private long burstStartedAt;
    private int burstBytes;
    private long originalChunks;
    private long originalPayloadBytes;
    private long repairChunks;
    private long repairPayloadBytes;
    private long controlPackets;

    InitialTransfer(List<SourceFile> files, int chunkSize, UUID sessionId, PacketSink sink, PacketSource source) {
        this.files = files;
        this.sessionId = sessionId;
        this.sink = sink;
        this.source = source;
        this.payload = ByteBuffer.allocateDirect(chunkSize);
    }

    void sendFiles() throws IOException, InterruptedException {
        long startedAt = System.nanoTime();
        announce(false);
        for (SourceFile file : files) {
            announceDuringTransferIfDue();
            sendFileInfo(file);
            handleRequest(0, false);
            sendFileChunks(file);
        }
        announce(true);
        printInitialStats(System.nanoTime() - startedAt);
    }

    void serveRequests() throws IOException, InterruptedException {
        long reportedRepairs = repairChunks;
        while (!Thread.currentThread().isInterrupted()) {
            if (System.nanoTime() - nextAnnouncement >= 0) {
                announce(true);
                if (repairChunks != reportedRepairs) {
                    printRepairStats();
                    reportedRepairs = repairChunks;
                }
                continue;
            }
            collectRequests(requestTimeoutMillis());
            if (!repairs.isEmpty() && System.nanoTime() - repairReadyAt >= 0) {
                sendRepairBurst();
            }
        }
    }

    private void printInitialStats(long elapsedNanos) {
        double seconds = Math.max(1, elapsedNanos) / (double) NANOS_PER_SECOND;
        System.out.printf(Locale.ROOT, """

                Initial pass statistics
                  Original chunks   %,d
                  Payload bytes     %,d
                  Control packets   %,d
                  Elapsed time      %.3f s
                  Throughput        %,.1f chunks/s
                """, originalChunks, originalPayloadBytes, controlPackets, seconds, originalChunks / seconds);
    }

    private void printRepairStats() {
        System.out.printf(Locale.ROOT, """

                Repair statistics (cumulative)
                  Repair chunks     %,d
                  Payload bytes     %,d
                  Control packets   %,d (session total)
                """, repairChunks, repairPayloadBytes, controlPackets);
    }

    private long requestTimeoutMillis() {
        long now = System.nanoTime();
        long remaining = nextAnnouncement - now;
        if (!repairs.isEmpty()) {
            remaining = Math.min(remaining, repairReadyAt - now);
        }
        return remaining <= 0 ? 0 : Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining));
    }

    private void collectRequests(long timeoutMillis) throws IOException {
        for (int count = 0; count < MAX_REQUESTS_PER_BATCH; count++) {
            if (!handleRequest(timeoutMillis, true)) {
                return;
            }
            timeoutMillis = 0;
        }
    }

    private boolean handleRequest(long timeoutMillis, boolean allowRepairs) throws IOException {
        if (source.receive(request, timeoutMillis) == null) {
            return false;
        }
        Packets.Packet packet = Packets.decode(request);
        if (packet == null || !sessionId.equals(packet.sessionId())) {
            return true;
        }
        if (packet instanceof Packets.RequestFileInfo info && info.fileId() < files.size()) {
            sendFileInfo(files.get(info.fileId()));
        } else if (allowRepairs && packet instanceof Packets.RequestRepair repair
                && repair.fileId() < files.size() && repair.end() <= files.get(repair.fileId()).totalChunks()) {
            queueRepair(repair);
        }
        return true;
    }

    private void queueRepair(Packets.RequestRepair repair) {
        if (repairs.isEmpty()) {
            // Let requests from different receivers overlap before sending a repair
            repairReadyAt = System.nanoTime() + REPAIR_COLLECTION_NANOS;
        }
        repairs.add(repair.fileId(), repair.start(), repair.end());
    }

    private void sendRepairBurst() throws IOException, InterruptedException {
        int fileId = repairs.nextFile();
        SourceFile file = files.get(fileId);
        try (FileChannel channel = FileChannel.open(file.path())) {
            int sequence;
            while ((sequence = repairs.takeChunk(fileId)) != -1) {
                if (sendChunk(file, channel, sequence, true)) {
                    break;
                }
            }
        }
        repairs.rotate(fileId);
    }

    private void sendFileInfo(SourceFile file) throws IOException {
        String name = file.path().getFileName().toString();
        Packets.encode(datagram, new Packets.FileInfo(sessionId, file.id(), file.size(),
                file.chunkSize(), file.totalChunks(), file.crc32(), name));
        sendControl();
    }

    private void sendFileChunks(SourceFile file) throws IOException, InterruptedException {
        try (FileChannel channel = FileChannel.open(file.path())) {
            for (int sequence = 0; sequence < file.totalChunks(); sequence++) {
                announceDuringTransferIfDue();
                if (sendChunk(file, channel, sequence, false)) {
                    // Check requests between bursts so the initial pass keeps moving
                    handleRequest(0, false);
                }
            }
        }
    }

    private boolean sendChunk(SourceFile file, FileChannel channel, int sequence, boolean repair)
            throws IOException, InterruptedException {
        long crc32 = file.readChunk(channel, sequence, payload, checksum);
        Packets.encode(datagram, new Packets.Data(sessionId, file.id(), sequence,
                file.totalChunks(), crc32, repair, payload));
        return sendPacedData(payload.remaining(), repair);
    }

    private void announceDuringTransferIfDue() throws IOException {
        if (System.nanoTime() - nextAnnouncement >= 0) {
            announce(false);
        }
    }

    private void announce(boolean initialComplete) throws IOException {
        Packets.encode(datagram, new Packets.Announce(sessionId, files.size(), initialComplete));
        sendControl();
        nextAnnouncement = System.nanoTime() + ANNOUNCE_INTERVAL_NANOS;
    }

    private void sendControl() throws IOException {
        sink.send(datagram);
        controlPackets++;
    }

    // Return true when a full burst has been sent and paced
    private boolean sendPacedData(int payloadBytes, boolean repair) throws IOException, InterruptedException {
        if (burstBytes == 0) {
            burstStartedAt = System.nanoTime();
        }

        // Charge tiny datagrams at least 1 KiB to limit the packet rate
        burstBytes += Math.max(MIN_DATA_CHARGE, datagram.remaining());
        sink.send(datagram);
        if (repair) {
            repairChunks++;
            repairPayloadBytes += payloadBytes;
        } else {
            originalChunks++;
            originalPayloadBytes += payloadBytes;
        }
        if (burstBytes < DATA_BURST_BYTES) {
            return false;
        }
        long burstNanos = burstBytes * NANOS_PER_SECOND / DATA_BYTES_PER_SECOND;
        waitUntil(burstStartedAt + burstNanos);
        burstBytes = 0;
        return true;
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
