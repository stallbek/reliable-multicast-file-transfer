import java.io.File;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.UUID;
import java.util.zip.CRC32;

final class Packets {
    static final int MAX_DATAGRAM_BYTES = 65_507;
    private static final int HEADER_BYTES = 2 + 2 * Long.BYTES;
    private static final int DATA_FIELDS_BYTES = 4 * Integer.BYTES + Byte.BYTES;
    static final int MAX_CHUNK_SIZE = MAX_DATAGRAM_BYTES - HEADER_BYTES - DATA_FIELDS_BYTES;
    private static final int FILE_INFO_FIELDS_BYTES = 4 * Integer.BYTES + Long.BYTES + Short.BYTES;
    private static final int REPAIR_FIELDS_BYTES = 3 * Integer.BYTES;

    private static final byte VERSION = 1;
    private static final byte ANNOUNCE = 1;
    private static final byte FILE_INFO = 2;
    private static final byte DATA = 3;
    private static final byte REQUEST_FILE_INFO = 4;
    private static final byte REQUEST_REPAIR = 5;

    private Packets() {}

    sealed interface Packet permits Announce, FileInfo, Data, RequestFileInfo, RequestRepair {
        UUID sessionId();
    }

    record Announce(UUID sessionId, int fileCount, boolean initialComplete) implements Packet {
        Announce {
            if (fileCount < 1) {
                throw new IllegalArgumentException("File count must be positive");
            }
        }
    }

    record FileInfo(UUID sessionId, int fileId, long size, int chunkSize, int totalChunks, long crc32,
                    String name) implements Packet {
        FileInfo {
            checkFileId(fileId);
            checkCrc32(crc32);
            if (size < 0 || chunkSize < 1 || chunkSize > MAX_CHUNK_SIZE
                    || totalChunks != chunkCount(size, chunkSize)) {
                throw new IllegalArgumentException("Invalid file size or chunk count");
            }

            // The receiver uses the name directly under its output directory
            Path path = Path.of(name);
            if (path.getRoot() != null || path.getNameCount() != 1 || name.indexOf('/') >= 0
                    || name.indexOf(File.separatorChar) >= 0 || name.isEmpty()
                    || name.equals(".") || name.equals("..")) {
                throw new IllegalArgumentException("Expected a file basename");
            }
        }
    }

    record Data(UUID sessionId, int fileId, int sequence, int totalChunks, long crc32, boolean repair,
                ByteBuffer payload) implements Packet {
        Data {
            checkFileId(fileId);
            checkCrc32(crc32);
            checkPayloadSize(payload);
            if (sequence < 0 || sequence >= totalChunks) {
                throw new IllegalArgumentException("Chunk number out of range");
            }
        }
    }

    record RequestFileInfo(UUID sessionId, int fileId) implements Packet {
        RequestFileInfo {
            checkFileId(fileId);
        }
    }

    record RequestRepair(UUID sessionId, int fileId, int start, int end) implements Packet {
        RequestRepair {
            checkFileId(fileId);
            if (start < 0 || end <= start) {
                throw new IllegalArgumentException("Invalid repair range");
            }
        }
    }

    // Each encoder leaves the output flipped and ready for the transport
    static void encode(ByteBuffer output, Announce packet) {
        writeHeader(output, ANNOUNCE, packet.sessionId(), Integer.BYTES + Byte.BYTES);
        output.putInt(packet.fileCount());
        writeFlag(output, packet.initialComplete());
        output.flip();
    }

    static void encode(ByteBuffer output, FileInfo packet) {
        ByteBuffer name;
        try {
            name = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(packet.name()));
        } catch (CharacterCodingException error) {
            throw new IllegalArgumentException("Filename must be valid UTF-8", error);
        }

        writeHeader(output, FILE_INFO, packet.sessionId(), FILE_INFO_FIELDS_BYTES + name.remaining());
        output.putInt(packet.fileId());
        output.putLong(packet.size());
        output.putInt(packet.chunkSize());
        output.putInt(packet.totalChunks());
        output.putInt((int) packet.crc32());
        output.putShort((short) name.remaining());
        output.put(name);
        output.flip();
    }

    static void encode(ByteBuffer output, Data packet) {
        ByteBuffer payload = packet.payload().duplicate();
        checkPayloadSize(payload);
        writeHeader(output, DATA, packet.sessionId(), DATA_FIELDS_BYTES + payload.remaining());
        output.putInt(packet.fileId());
        output.putInt(packet.sequence());
        output.putInt(packet.totalChunks());
        output.putInt((int) packet.crc32());
        writeFlag(output, packet.repair());
        output.put(payload);
        output.flip();
    }

    static void encode(ByteBuffer output, RequestFileInfo packet) {
        writeHeader(output, REQUEST_FILE_INFO, packet.sessionId(), Integer.BYTES);
        output.putInt(packet.fileId());
        output.flip();
    }

    static void encode(ByteBuffer output, RequestRepair packet) {
        writeHeader(output, REQUEST_REPAIR, packet.sessionId(), REPAIR_FIELDS_BYTES);
        output.putInt(packet.fileId());
        output.putInt(packet.start());
        output.putInt(packet.end());
        output.flip();
    }

    // Return null for malformed packets and keep the caller's buffer position
    static Packet decode(ByteBuffer datagram) {
        if (datagram.remaining() < HEADER_BYTES || datagram.remaining() > MAX_DATAGRAM_BYTES) {
            return null;
        }

        ByteBuffer input = datagram.slice().order(ByteOrder.BIG_ENDIAN);
        if (input.get() != VERSION) {
            return null;
        }

        byte type = input.get();
        UUID sessionId = new UUID(input.getLong(), input.getLong());
        try {
            Packet packet = switch (type) {
                case ANNOUNCE -> new Announce(sessionId, input.getInt(), readFlag(input));
                case FILE_INFO -> decodeFileInfo(input, sessionId);
                case DATA -> decodeData(input, sessionId);
                case REQUEST_FILE_INFO -> new RequestFileInfo(sessionId, input.getInt());
                case REQUEST_REPAIR -> new RequestRepair(sessionId, input.getInt(), input.getInt(), input.getInt());
                default -> null;
            };
            return input.hasRemaining() ? null : packet;
        } catch (BufferUnderflowException | CharacterCodingException | IllegalArgumentException malformed) {
            return null;
        }
    }

    static long chunkCount(long size, int chunkSize) {
        return size == 0 ? 0 : 1 + (size - 1) / chunkSize;
    }

    private static void writeHeader(ByteBuffer output, byte type, UUID sessionId, int fieldsBytes) {
        int packetBytes = HEADER_BYTES + fieldsBytes;
        if (packetBytes > MAX_DATAGRAM_BYTES || packetBytes > output.capacity()) {
            throw new IllegalArgumentException("Packet is too large for the datagram buffer");
        }
        output.clear();
        output.order(ByteOrder.BIG_ENDIAN);
        output.put(VERSION);
        output.put(type);
        output.putLong(sessionId.getMostSignificantBits());
        output.putLong(sessionId.getLeastSignificantBits());
    }

    private static FileInfo decodeFileInfo(ByteBuffer input, UUID sessionId) throws CharacterCodingException {
        int fileId = input.getInt();
        long size = input.getLong();
        int chunkSize = input.getInt();
        int totalChunks = input.getInt();
        long crc32 = Integer.toUnsignedLong(input.getInt());
        int nameBytes = Short.toUnsignedInt(input.getShort());
        if (nameBytes != input.remaining()) {
            return null;
        }
        String name = StandardCharsets.UTF_8.newDecoder().decode(input).toString();
        return new FileInfo(sessionId, fileId, size, chunkSize, totalChunks, crc32, name);
    }

    private static Data decodeData(ByteBuffer input, UUID sessionId) {
        int fileId = input.getInt();
        int sequence = input.getInt();
        int totalChunks = input.getInt();
        long crc32 = Integer.toUnsignedLong(input.getInt());
        boolean repair = readFlag(input);

        // The payload shares the receive buffer and must be used before the next read
        ByteBuffer payload = input.slice().asReadOnlyBuffer();
        Data packet = new Data(sessionId, fileId, sequence, totalChunks, crc32, repair, payload);
        CRC32 checksum = new CRC32();
        checksum.update(input);
        return crc32 == checksum.getValue() ? packet : null;
    }

    private static void writeFlag(ByteBuffer output, boolean value) {
        output.put((byte) (value ? 1 : 0));
    }

    private static boolean readFlag(ByteBuffer input) {
        return switch (input.get()) {
            case 0 -> false;
            case 1 -> true;
            default -> throw new IllegalArgumentException("Invalid packet flag");
        };
    }

    private static void checkFileId(int fileId) {
        if (fileId < 0) {
            throw new IllegalArgumentException("File ID must be nonnegative");
        }
    }

    private static void checkCrc32(long crc32) {
        if (crc32 < 0 || crc32 > 0xffff_ffffL) {
            throw new IllegalArgumentException("CRC32 must fit in 32 bits");
        }
    }

    private static void checkPayloadSize(ByteBuffer payload) {
        if (!payload.hasRemaining() || payload.remaining() > MAX_CHUNK_SIZE) {
            throw new IllegalArgumentException("Invalid data payload size");
        }
    }
}
