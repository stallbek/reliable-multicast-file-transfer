import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.net.SocketAddress;




public final class Receiver {

    private static final String MULTICAST_GROUP = "239.0.0.1";
    private static final int MULTICAST_PORT = 5000; // where the sender's packet arrive
    private static final int POLL_TIMEOUT_MILLIS = 500;
    private static final String USAGE = "Usage: java -cp build Receiver [--id n] [--interface name] [--drop n] [--out folder]";
    private static final String RECEIVE_FOLDER = "received_files";

    record Options(int receiverId, String interfaceName, int dropInterval, Path outputFolderPath) {}
    

    public static void main(String[] args) {
        try {
            Options options = parseArguments(args); // if it's invalid it's caught by IllegalArgumentException

            // open a transport
            try (MulticastTransport transport = MulticastTransport.open(
                MULTICAST_GROUP, 0, MULTICAST_PORT, options.interfaceName())) {
                    // sendPort = 0 cuz receiver never multicasts. its request go thru sendTo
                   
                transport.setupReceive();
                // binds port and joins group (on the chosen adapter)
                // tells os and network thru IGMP that this machine wants packets sent to MULTICAST_GROUP

                // print a startup line
                System.out.println("[R" + options.receiverId() + "] Receiver started, listening on " + MULTICAST_GROUP + ":" + MULTICAST_PORT);
            
                // Run the receive loop until every file is verified and saved (real work)
                new ReceiverSession(options, transport).run();
            }

            // when the try with resources ends, java calls transport.close() automatically
    
        
        } catch (IllegalArgumentException error) {
            System.err.println(error.getMessage());
            System.err.println(USAGE);
            System.exit(2);
        } catch (IOException error) { // network or file err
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
        } catch (NumberFormatException error) { // if value is not a number
            throw new IllegalArgumentException("Expected a positive integer after " + optionName + ": " + value);
        }
        if (number < 1) {
            throw new IllegalArgumentException("Expected a positive integer after " + optionName + ": " + value);
        }
        return number;
    }


    
}
