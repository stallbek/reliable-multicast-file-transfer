import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.time.LocalTime;



// Everything one receiver knows about the current distribution session
public final class ReceiverSession {
    // Shorter poll so the repair timer is checked often even when no packets arrive
    private static final int POLL_TIMEOUT_MILLIS = 100;

    // Ask for repairs only after this long without any new chunk, so we never ask while data is still flowing
    private static final long REPAIR_IDLE_NANOS = TimeUnit.MILLISECONDS.toNanos(300);

    // After asking, wait at least this long before asking again
    private static final long REPAIR_RETRY_NANOS = TimeUnit.MILLISECONDS.toNanos(1000);

    // Random extra delay so receivers that lost the same chunks do not all ask at the same instant
    private static final long REPAIR_JITTER_NANOS = TimeUnit.MILLISECONDS.toNanos(200);

    // Upper bound on RequestRepair packets per file per round, to keep control traffic small
    private static final int MAX_RANGES_PER_ROUND = 64;

    // Requests are tiny: a 18-byte header plus at most three ints
    private static final int REQUEST_BUFFER_BYTES = 64;

    // How many ranges to spell out in one log line before abbreviating
    private static final int MAX_RANGES_LOGGED = 10;

    private static final DateTimeFormatter LOG_TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private final Receiver.Options options;
    private final MulticastTransport transport; // open socket, passed in from Receiver.main

    // Incoming packets land here; a Data payload points into this buffer until the next read
    private final ByteBuffer receiveBuffer = ByteBuffer.allocate(Packets.MAX_DATAGRAM_BYTES);

    // Separate buffer for outgoing requests so we never overwrite a payload we are still using
    private final ByteBuffer requestBuffer = ByteBuffer.allocate(REQUEST_BUFFER_BYTES);

    // Each receiver gets its own subfolder so two receivers on one machine never share files
    private final Path outputFolder; 


    // Session state, reset whenever the sender restarts
    private UUID sessionId; // sender's session
    private SocketAddress senderAddress; // where the request go
    private int fileCount; // from sender's announce
    private boolean initialComplete; // from sender's announce
    private final Map<Integer, IncomingFile> files = new HashMap<>(); // fileID -> IncomingFile

    // Repair timer state, in System.nanoTime() units
    private long lastChunkAt; // when we last wrote a new chunk
    private long nextRepairAt; // earliest time we may ask again
    // When this receiver joined the session, for the end-to-end timing in the summary
    private long joinedAt;

    // Statistics (long to avoid overflowing on big files)
    private long dataPackets;
    private long unknownFileDataPackets;
    private long corruptPackets;
    private long requestsSent;
    private long repairRequestsSent;
    private long checksumFailures;
    private long chunksWritten;
    private long repairedChunks;
    private long duplicateChunks;
    private long droppedChunks;
    private long mismatchedChunks;
    private long repairRounds;
    


    ReceiverSession(Receiver.Options options, MulticastTransport transport) {
        this.options = options;
        this.transport = transport;
        this.outputFolder = options.outputFolderPath().resolve("receiver" + options.receiverId());
    }

    void run() throws IOException {
        if (options.dropInterval() > 0) {
            log("Loss simulation on: dropping every original chunk whose number + 1 is a multiple of "
                    + options.dropInterval());
        }

        // Keep going until every announced file has been verified and saved
        while (!allFilesSaved()) {
            // waits up to 100 ms for a packet
            SocketAddress source = transport.pollReceive(receiveBuffer, POLL_TIMEOUT_MILLIS);
            if (source != null) {
                handlePacket(source);
            }

            // Runs after every packet and every timeout, so repairs are requested even when the network is quiet
            maybeRequestRepairs(); // matters for late joiner
        }

        log("All " + fileCount + " file(s) verified and saved to " + outputFolder);
        printSummary();
    }

    // Done once we know how many files there are, have info for each, and every one passed its checksum
    private boolean allFilesSaved() {
        if (fileCount == 0 || files.size() < fileCount) {
            return false;
        }
        for (IncomingFile file : files.values()) {
            if (!file.isSaved()) {
                return false;
            }
        }
        return true;
    }

    // NAK-style recovery: once data stops flowing, ask the sender for exactly the chunks we are missing
    private void maybeRequestRepairs() throws IOException {
        // The sender ignores repair requests during its first pass, so wait until it has finished
        if (sessionId == null || !initialComplete) {
            return;
        }

        long now = System.nanoTime();
        if (now - lastChunkAt < REPAIR_IDLE_NANOS || now - nextRepairAt < 0) {
            // chunks are still arriving, so wait || a round ran recently, so wait
            return;
        }

        boolean requested = false;
        for (IncomingFile file : files.values()) {
            if (file.isComplete()) {
                continue;
            }
            // its gaps [start, end)
            List<int[]> ranges = file.missingRanges(MAX_RANGES_PER_ROUND);
            for (int[] range : ranges) {
                // encode one requestRepair packet per range
                Packets.encode(requestBuffer,
                        new Packets.RequestRepair(sessionId, file.info().fileId(), range[0], range[1]));
                sendRequest(); // unicast to the sender
                repairRequestsSent++;
            }
            log(String.format("Requesting repair for file #%d %s: %d chunk(s) missing, ranges %s",
                    file.info().fileId(), file.info().name(), file.missingCount(), describe(ranges)));
            requested = true;
        }

        if (requested) {
            repairRounds++;
            // schedule the next earliest moment
            long jitter = ThreadLocalRandom.current().nextLong(REPAIR_JITTER_NANOS + 1);
            nextRepairAt = now + REPAIR_RETRY_NANOS + jitter;
        }
    }

    private void handlePacket(SocketAddress source) throws IOException {
        Packets.Packet packet = Packets.decode(receiveBuffer);
        if (packet == null) { // chunck level integrity check
            corruptPackets++;
            // a wrong version, unknown type, truncated packet, or a data chunk whose CRC32 doesn't match its payload
            log("Discarded a corrupt or malformed packet (" + corruptPackets + " so far)");
            return;
        }
        // Requests are meant for the sender, so another receiver's request is not ours to handle
        if (packet instanceof Packets.RequestFileInfo || packet instanceof Packets.RequestRepair) {
            return;
        }
        // passes through the session rule before being handled
        trackSession(packet.sessionId(), source);

        if (packet instanceof Packets.Announce announce) {
            handleAnnounce(announce);
        } else if (packet instanceof Packets.FileInfo info) {
            handleFileInfo(info);
        } else if (packet instanceof Packets.Data data) {
            handleData(data);
        }
    }

    // Adopt the first session we hear, follow the sender's address, and start over if the sender restarts
    // The first packet of any type sets the session
    private void trackSession(UUID packetSession, SocketAddress source) throws IOException {
        if (sessionId == null) {
            sessionId = packetSession;
            joinedAt = System.nanoTime();
            lastChunkAt = joinedAt;
            log("Joined session " + sessionId + " from sender " + source);
        } else if (!sessionId.equals(packetSession)) { // the sender was restarted
            log("Sender restarted: leaving session " + sessionId + " for " + packetSession);
            reset();
            sessionId = packetSession;
        }
        senderAddress = source;
    }


    private void reset() throws IOException {
        fileCount = 0;
        initialComplete = false;

        // Unfinished partial files belong to the old session, so close and delete them
        for (IncomingFile file : files.values()) {
            if (!file.isSaved()) {
                file.close();
                Files.deleteIfExists(file.partPath());
            }
        }
        files.clear();
        joinedAt = System.nanoTime();
        lastChunkAt = joinedAt;
        nextRepairAt = 0;

        dataPackets = 0;
        chunksWritten = 0;
        duplicateChunks = 0;
        repairedChunks = 0;
        droppedChunks = 0;
        mismatchedChunks = 0;
        unknownFileDataPackets = 0;
        corruptPackets = 0;
        requestsSent = 0;
        repairRequestsSent = 0;
        checksumFailures = 0;
        repairRounds = 0;

    }

    private void handleAnnounce(Packets.Announce announce) throws IOException {
        // Announcements repeat every 2 s, so only log when something changes (avoid filling up terminal)
        if (announce.fileCount() != fileCount || announce.initialComplete() != initialComplete) {
            log(String.format("Announce: %d file(s), initial pass complete = %b",
                    announce.fileCount(), announce.initialComplete()));
        }
        fileCount = announce.fileCount();
        initialComplete = announce.initialComplete();

        // Each announcement doubles as a retry timer for anything we still do not know about
        requestMissingFileInfo();
    }

    // runs every announcement (2s)
    private void requestMissingFileInfo() throws IOException {
        for (int fileId = 0; fileId < fileCount; fileId++) {
            if (!files.containsKey(fileId)) {
                Packets.encode(requestBuffer, new Packets.RequestFileInfo(sessionId, fileId));
                sendRequest();
                log("Requested FileInfo for file #" + fileId);
            }
        }
    }

    // The sender multicasts FileInfo whenever any receiver asks, so copies arrive repeatedly. Only the first one counts.
    private void handleFileInfo(Packets.FileInfo info) throws IOException {
        // The sender repeats FileInfo whenever any receiver asks, so ignore copies we already have
        if (files.containsKey(info.fileId())) {
            return;
        }
        IncomingFile file = IncomingFile.open(info, outputFolder);
        files.put(info.fileId(), file); // creates the empty .part file in receiverN.parts/ and starts tracking it
        log(String.format("FileInfo: #%d %s, %d bytes, %d chunk(s), CRC32 %08x -> writing to %s",
                info.fileId(), info.name(), info.size(), info.totalChunks(), info.crc32(), file.partPath()));
    
        // An empty file has no chunks to wait for, so it is already complete
        if (file.isComplete()) {
            finishFile(file);
        }
    }

    private void handleData(Packets.Data data) throws IOException{
        dataPackets++;

        // Without FileInfo we do not know the file's name or size yet
        IncomingFile file = files.get(data.fileId());
        if (file == null) {
            unknownFileDataPackets++;
            return; // cannot place the chunk, skip (repairs will resend this chunk later)
        }

        // The chunk must agree with the FileInfo, otherwise writing it would corrupt the file
        if (data.totalChunks() != file.info().totalChunks()
                || data.payload().remaining() != file.expectedLength(data.sequence())) {
            mismatchedChunks++;
            log("Discarded chunk " + data.sequence() + " of file #" + data.fileId()
                    + ": it does not match the file's info");
            return;
        }

        // Loss simulation: throw away selected original chunks, but never a repair
        if (shouldDrop(data)) {
            droppedChunks++;
            file.markDropped(data.sequence());
            log("Simulated loss: dropped original chunk " + data.sequence() + " of file #" + data.fileId());
            return;
        }

        // Repairs are multicast to everyone, so we often hear chunks we already have
        if (file.has(data.sequence())) {
            duplicateChunks++;
            return;
        }

        // The payload points into receiveBuffer, so it must be written before the next read
        file.write(data.sequence(), data.payload(), data.repair());
        chunksWritten++;
        lastChunkAt = System.nanoTime(); // tells the repair timer that data is still flowing

        if (data.repair()) {
            repairedChunks++; // counts repairs and reports when a deliberately dropped chunk comes back
            if (file.wasDropped(data.sequence())) {
                log("Recovered dropped chunk " + data.sequence() + " of file #" + data.fileId() + " via repair");
            }
        }

        if (file.isComplete()) {
            log(String.format("File #%d %s: all %d chunk(s) received (%d original, %d via repair)",
                    data.fileId(), file.info().name(), file.info().totalChunks(), file.originalCount(), file.repairedCount()));
        
            finishFile(file); // file level validation        
        }
    }
    

    // File-level validation: checksum the reassembled file and only keep it if it matches the sender's CRC32
    private void finishFile(IncomingFile file) throws IOException {
        Packets.FileInfo info = file.info();
        IncomingFile.Checksums checksums = file.computeChecksums();
        boolean matches = checksums.crc32() == info.crc32();

        log(String.format("Verifying %s: sender CRC32 %08x, received CRC32 %08x -> %s",
                info.name(), info.crc32(), checksums.crc32(), matches ? "MATCH" : "MISMATCH"));

        if (!matches) {
            // Should not happen because every chunk was checked, but never keep a bad file
            checksumFailures++;
            log("Checksum failed for " + info.name() + ", discarding it and requesting every chunk again");
            file.restart(); // file is emptied and every chunk counts as missing again, so the normal repair logic fetches the whole file again
            lastChunkAt = System.nanoTime();
            return;
        }

        file.save();
        log(String.format("Saved %s (%d bytes, SHA-256 %s)", file.finalPath(), info.size(), checksums.sha256()));
    }

    private void printSummary() {
        double seconds = Math.max(1, System.nanoTime() - joinedAt) / 1e9;
        long totalBytes = 0;
        for (IncomingFile file : files.values()) {
            totalBytes += file.info().size();
        }

        System.out.printf("""

                [R%d] Receiver statistics
                  Files saved             %,d (%,d bytes)
                  Time since joining      %.3f s
                  Throughput              %,.1f data packets/s, %,.1f KB/s
                  Data packets received   %,d
                  Chunks written          %,d (%,d original, %,d via repair)
                  Duplicate chunks        %,d
                  Simulated drops         %,d
                  Corrupt packets         %,d
                  Mismatched chunks       %,d
                  Chunks before FileInfo  %,d
                  Checksum failures       %,d
                  Requests sent           %,d (%,d repair ranges in %,d round(s))
                """,
                options.receiverId(), files.size(), totalBytes, seconds,
                dataPackets / seconds, totalBytes / 1024.0 / seconds,
                dataPackets, chunksWritten, chunksWritten - repairedChunks, repairedChunks,
                duplicateChunks, droppedChunks, corruptPackets, mismatchedChunks,
                unknownFileDataPackets, checksumFailures,
                requestsSent, repairRequestsSent, repairRounds);
    }

    private boolean shouldDrop(Packets.Data data) {
        int interval = options.dropInterval();
        return interval > 0 && !data.repair() && (data.sequence() + 1) % interval == 0;
        // --drop is on && it's an original chunk && its number + 1 is a multiple of the interval
    }

    // Unicast the encoded request to the address the sender's packets came from
    private void sendRequest() throws IOException {
        transport.sendTo(requestBuffer, senderAddress);
        requestsSent++;
    }

    private void log(String message) {
        System.out.println(LocalTime.now().format(LOG_TIME) + " [R" + options.receiverId() + "] " + message);
    }

    // Turn ranges into text such as "[19,20) [39,40) ... (+5 more)"
    private static String describe(List<int[]> ranges) {
        StringBuilder text = new StringBuilder();
        int shown = Math.min(ranges.size(), MAX_RANGES_LOGGED);
        for (int i = 0; i < shown; i++) {
            int[] range = ranges.get(i);
            text.append('[').append(range[0]).append(',').append(range[1]).append(") ");
        }
        if (ranges.size() > shown) {
            text.append("... (+").append(ranges.size() - shown).append(" more)");
        }
        return text.toString().trim();
    }
    
}
