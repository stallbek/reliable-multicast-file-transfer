import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.net.SocketAddress;




public final class Receiver {

    private static final String MULTICAST_GROUP = "239.0.0.1";
    private static final int MULTICAST_PORT = 5000;
    private static final int POLL_TIMEOUT_MILLIS = 500;
    private static final String USAGE = "Usage: java -cp build Receiver [--id n] [--interface name] [--drop n] [--out folder]";
    private static final String RECEIVE_FOLDER = "received_files";

    private record Options(int receiverId, String interfaceName, int dropInterval, Path outputFolderPath) {}
    

    public static void main(String[] args) {
        try {
            Options options = parseArguments(args);

            // open a transport
            try (MulticastTransport transport = MulticastTransport.open(
                MULTICAST_GROUP, 0, MULTICAST_PORT, options.interfaceName())) {
                
                    transport.setupReceive();

                    // print a startup line
                    System.out.println("[R" + options.receiverId() + "] Receiver started, listening on " + MULTICAST_GROUP + ":" + MULTICAST_PORT);
                
                    // Receive loop
                    receiveLoop(transport, options);
            }
    
        
        } catch (IllegalArgumentException error) {
            System.err.println(error.getMessage());
            System.err.println(USAGE);
            System.exit(2);
        } catch (IOException error) {
            System.err.println(error.getMessage());
            System.exit(1);
        }
    }


    private static Options parseArguments(String[] args) {
        int id = 1; // default id
        int dropInterval = 0;
        String interfaceName = null;
        Path outputFolderPath = Path.of(RECEIVE_FOLDER);

        for (int index = 0; index < args.length; index++) {
            String argument = args[index];

            switch (argument) {
                case "--id" -> id = parsePositiveInt(requireValue(args, ++index, argument), argument);
                case "--interface" -> {
                    interfaceName = requireValue(args, ++index, argument);
                    if (interfaceName.isBlank() || interfaceName.startsWith("-")) {
                        throw new IllegalArgumentException("Expected an interface name after --interface");
                    }
                }
                case "--drop" -> dropInterval = parsePositiveInt(requireValue(args, ++index, argument), argument);
                case "--out" -> outputFolderPath = Path.of(requireValue(args, ++index, argument));
                default -> throw new IllegalArgumentException("Unknown option: " + argument);
            }
        }
        return new Options(id, interfaceName, dropInterval, outputFolderPath);
    }

    private static String requireValue(String[] args, int index, String option) {
        if (index == args.length) {
            throw new IllegalArgumentException("Missing value for " + option);
        }
        return args[index];
    }

    private static int parsePositiveInt(String value, String optionName) {
        int number;
        try {
            number = Integer.parseInt(value);
        } catch (NumberFormatException error) {
            throw new IllegalArgumentException("Expected a positive integer after " + optionName + ":" + value);
        }
        if (number < 1) {
            throw new IllegalArgumentException("Expected a positive integer after " + optionName + ":" + value);
        }
        return number;
    }

    private static void receiveLoop(MulticastTransport transport, Options options) throws IOException{

        // the buffer is created once and reused
        ByteBuffer buffer = ByteBuffer.allocate(Packets.MAX_DATAGRAM_BYTES);
        
        // count
        int corruptPackets = 0;
        int dataPackets = 0;

        while (true) {
            SocketAddress source = transport.pollReceive(buffer, POLL_TIMEOUT_MILLIS);
            if (source == null) {
                // nothing arrived before the timeout
                continue;
            } 

            // System.out.println("[R" + options.receiverId() + "] Packet Size: " + buffer.remaining() + " from " + source);

            // store packet
            Packets.Packet decodePacket = Packets.decode(buffer);
            if (decodePacket == null) {
                // increment it
                corruptPackets++;
                log(options, "Discarded a corrupt or malformed packet (" + corruptPackets + " so far)");
                continue;

            }

            if (decodePacket instanceof Packets.Announce announce) {
                handleAnnounce(announce, options);
            } else if (decodePacket instanceof Packets.FileInfo info) {
                handleFileInfo(info, options);
            } else if (decodePacket instanceof Packets.Data data) {
                dataPackets++;
                handleData(data, options, dataPackets);
            } 
            // anything else is ignored

            
        }
    }

    // prefix every line with receiver's id
    private static void log(Options options, String message) {
        System.out.println("[R" + options.receiverId() + "] " + message);
    }


    // prints the file count and whether the sender's first pass has finished
    private static void handleAnnounce(Packets.Announce announce, Options options) {
        
        log(options, String.format("Announce: %d file(s), initial pass complete = %b",
                announce.fileCount(), announce.initialComplete()));


    }

    // prints the metadata the sender sent for one file
    private static void handleFileInfo(Packets.FileInfo info, Options options) {
        log(options, String.format("FileInfo: #%d %s, %d bytes, %d chunk(s), CRC32 %08x",
                info.fileId(), info.name(), info.size(), info.totalChunks(), info.crc32()));
        
        
    }

    // prints only when the last chunk of a file arrives
    private static void handleData(Packets.Data data, Options options, int dataPackets) {
        
        if (data.sequence() == data.totalChunks() - 1) {
            log(options, String.format("Data: file %d reached its last chunk, %d data packet(s) so far",
                    data.fileId(), dataPackets));
        }
    }


    
}
