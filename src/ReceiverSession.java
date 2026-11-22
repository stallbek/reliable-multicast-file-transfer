import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;


// Everything one receiver knows about the current distribution session
public final class ReceiverSession {
    private static final int POLL_TIMEOUT_MILLIS = 500;

    // Requests are tiny: a 18-byte header plus at most three ints
    private static final int REQUEST_BUFFER_BYTES = 64;

    private final Receiver.Options options;
    private final MulticastTransport transport;

    // Incoming packets land here; a Data payload points into this buffer until the next read
    private final ByteBuffer receiveBuffer = ByteBuffer.allocate(Packets.MAX_DATAGRAM_BYTES);

    // Separate buffer for outgoing requests so we never overwrite a payload we are still using
    private final ByteBuffer requestBuffer = ByteBuffer.allocate(REQUEST_BUFFER_BYTES);

    // Session state, reset whenever the sender restarts
    private UUID sessionId;
    private SocketAddress senderAddress;
    private int fileCount;
    private boolean initialComplete;
    private final Map<Integer, Packets.FileInfo> files = new HashMap<>();

    // Statistics (avoid overflowing on big files)
    private long dataPackets;
    private long unknownFileDataPackets;
    private long corruptPackets;
    private long requestsSent;


    ReceiverSession(Receiver.Options options, MulticastTransport transport) {
        this.options = options;
        this.transport = transport;
    }

    void run() throws IOException {
        while (true) {
            SocketAddress source = transport.pollReceive(receiveBuffer, POLL_TIMEOUT_MILLIS);
            if (source == null) {
                // Nothing arrived before the timeout
                continue;
            }

            Packets.Packet packet = Packets.decode(receiveBuffer);
            if (packet == null) {
                corruptPackets++;
                log("Discarded a corrupt or malformed packet (" + corruptPackets + " so far)");
                continue;
            }

            // Requests are meant for the sender, so another receiver's request is not ours to handle
            if (packet instanceof Packets.RequestFileInfo || packet instanceof Packets.RequestRepair) {
                continue;
            }

            trackSession(packet.sessionId(), source);

            if (packet instanceof Packets.Announce announce) {
                handleAnnounce(announce);
            } else if (packet instanceof Packets.FileInfo info) {
                handleFileInfo(info);
            } else if (packet instanceof Packets.Data data) {
                handleData(data);
            }
            // anything else is ignored
        }
    }

    // Adopt the first session we hear, follow the sender's address, and start over if the sender restarts
    private void trackSession(UUID packetSession, SocketAddress source) {
        if (sessionId == null) {
            sessionId = packetSession;
            log("Joined session " + sessionId + " from sender " + source);
        } else if (!sessionId.equals(packetSession)) {
            log("Sender restarted: leaving session " + sessionId + " for " + packetSession);
            reset();
            sessionId = packetSession;
        }
        senderAddress = source;
    }


    private void reset() {
        fileCount = 0;
        initialComplete = false;
        files.clear();
        dataPackets = 0;
        unknownFileDataPackets = 0;
        corruptPackets = 0;
        requestsSent = 0;
    }

    private void handleAnnounce(Packets.Announce announce) throws IOException {
        // Announcements repeat every 2 s, so only log when something changes
        if (announce.fileCount() != fileCount || announce.initialComplete() != initialComplete) {
            log(String.format("Announce: %d file(s), initial pass complete = %b",
                    announce.fileCount(), announce.initialComplete()));
        }
        fileCount = announce.fileCount();
        initialComplete = announce.initialComplete();

        // Each announcement doubles as a retry timer for anything we still do not know about
        requestMissingFileInfo();
    }

    private void requestMissingFileInfo() throws IOException {
        for (int fileId = 0; fileId < fileCount; fileId++) {
            if (!files.containsKey(fileId)) {
                Packets.encode(requestBuffer, new Packets.RequestFileInfo(sessionId, fileId));
                sendRequest();
                log("Requested FileInfo for file #" + fileId);
            }
        }
    }

    private void handleFileInfo(Packets.FileInfo info) {
        // The sender repeats FileInfo whenever any receiver asks, so ignore copies we already have
        if (files.containsKey(info.fileId())) {
            return;
        }
        files.put(info.fileId(), info);
        log(String.format("FileInfo: #%d %s, %d bytes, %d chunk(s), CRC32 %08x",
                info.fileId(), info.name(), info.size(), info.totalChunks(), info.crc32()));
    }

    private void handleData(Packets.Data data) {
        dataPackets++;

        // Without FileInfo we do not know the file's name or size yet; repairs will resend this chunk later
        if (!files.containsKey(data.fileId())) {
            unknownFileDataPackets++;
            return;
        }

        if (data.sequence() == data.totalChunks() - 1) {
            log(String.format("Data: file %d reached its last chunk, %d data packet(s) so far",
                    data.fileId(), dataPackets));
        }
    }

    // Unicast the encoded request to the address the sender's packets came from
    private void sendRequest() throws IOException {
        transport.sendTo(requestBuffer, senderAddress);
        requestsSent++;
    }

    private void log(String message) {
        System.out.println("[R" + options.receiverId() + "] " + message);
    }
    
}
