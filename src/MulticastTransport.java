import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.SocketAddress;
import java.net.SocketException;
import java.net.StandardProtocolFamily;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;

// Shared UDP socket setup for the sender and receivers
// Use one thread per transport because send and receive share a selector
final class MulticastTransport implements Closeable {
    private static final int RECEIVE_TIMEOUT_MILLIS = 1000;

    private final DatagramChannel channel;
    private final Selector selector;
    private final SelectionKey socketKey;
    private final InetSocketAddress destination;
    private final InetSocketAddress localAddress;
    private final NetworkInterface network;

    private MulticastTransport(DatagramChannel channel, Selector selector, SelectionKey socketKey,
                               InetSocketAddress destination, InetSocketAddress localAddress,
                               NetworkInterface network) {
        this.channel = channel;
        this.selector = selector;
        this.socketKey = socketKey;
        this.destination = destination;
        this.localAddress = localAddress;
        this.network = network;
    }

    static MulticastTransport open(String groupAddress, int sendPort, int receivePort) throws IOException {
        return open(groupAddress, sendPort, receivePort, null);
    }

    static MulticastTransport open(String groupAddress, int sendPort, int receivePort, String interfaceName)
            throws IOException {
        InetAddress group = InetAddress.getByName(groupAddress);
        if (!(group instanceof Inet4Address) || !group.isMulticastAddress()) {
            throw new IllegalArgumentException("Expected an IPv4 multicast address: " + groupAddress);
        }

        // The destination is where we send and the local address is where a receiver binds
        InetSocketAddress destination = new InetSocketAddress(group, sendPort);
        InetSocketAddress localAddress = new InetSocketAddress("0.0.0.0", receivePort);
        NetworkInterface network = selectInterface(interfaceName);
        Selector selector = Selector.open();

        try {
            DatagramChannel channel = DatagramChannel.open(StandardProtocolFamily.INET);
            try {
                // Allow receivers on the same machine to share a port
                channel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
                if (channel.supportedOptions().contains(StandardSocketOptions.SO_REUSEPORT)) {
                    channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
                }

                // Send multicast on the same adapter used to join the group
                channel.setOption(StandardSocketOptions.IP_MULTICAST_IF, network);

                // Let receivers on this machine hear the sender too
                channel.setOption(StandardSocketOptions.IP_MULTICAST_LOOP, true);

                // A selector needs a nonblocking channel so it can check for data without reading it
                channel.configureBlocking(false);
                SelectionKey socketKey = channel.register(selector, SelectionKey.OP_READ);
                return new MulticastTransport(channel, selector, socketKey, destination, localAddress, network);
            } catch (IOException | RuntimeException failure) {
                closeAfterFailure(channel, failure);
                throw failure;
            }
        } catch (IOException | RuntimeException failure) {
            closeAfterFailure(selector, failure);
            throw failure;
        }
    }

    private static NetworkInterface selectInterface(String name) throws SocketException {
        if (name != null) {
            NetworkInterface network = NetworkInterface.getByName(name);
            if (network != null && supportsIpv4Multicast(network)) {
                return network;
            }
            throw new SocketException("Interface is not active with IPv4 multicast: " + name);
        }

        // Prefer a local network adapter over loopback or point to point links
        NetworkInterface fallback = null;
        for (NetworkInterface network : NetworkInterface.networkInterfaces().toList()) {
            if (!supportsIpv4Multicast(network)) {
                continue;
            }
            if (!network.isLoopback() && !network.isPointToPoint()) {
                return network;
            }
            if (fallback == null) {
                fallback = network;
            }
        }
        if (fallback != null) {
            return fallback;
        }
        throw new SocketException("No active interface supports IPv4 multicast");
    }

    private static boolean supportsIpv4Multicast(NetworkInterface network) throws SocketException {
        return network.isUp() && network.supportsMulticast()
                && network.inetAddresses().anyMatch(Inet4Address.class::isInstance);
    }

    void setupReceive() throws IOException {
        try {
            // Bind the UDP port first and then subscribe to the multicast group
            bindUnicast();
            channel.join(destination.getAddress(), network);
        } catch (IOException | RuntimeException failure) {
            closeAfterFailure(this, failure);
            throw failure;
        }
    }

    // Bind a request port without joining the multicast group
    void bindUnicast() throws IOException {
        channel.bind(localAddress);
    }

    int send(ByteBuffer packet) throws IOException {
        if (destination.getPort() == 0) {
            throw new SocketException("A send port is required to send a packet");
        }
        
        int sent = sendTo(packet, destination);

        return sent;
    }

    // return the bytes sent
    // receiver calls sendTo to reach the sender
    int sendTo(ByteBuffer packet, SocketAddress targetAddress) throws IOException {

        int start = packet.position();

        try {
            // send to the given address instead of the group
            int sent = channel.send(packet, targetAddress);

            // Wait if the socket cannot accept the packet yet
            while (sent == 0 && packet.hasRemaining()) {
                waitFor(SelectionKey.OP_WRITE, 0);
                sent = channel.send(packet, targetAddress);
            }
            return sent;
        } finally {
            // Keep the caller's buffer ready to send again if needed
            packet.position(start);
        }
    }


    // Wait up to one second for a packet without taking it out of the socket
    boolean checkReceive() throws IOException {
        return waitFor(SelectionKey.OP_READ, RECEIVE_TIMEOUT_MILLIS);
    }

    // Read one packet, waiting if the socket has no data yet
    SocketAddress receive(ByteBuffer buffer) throws IOException {
        SocketAddress source = readDatagram(buffer);
        while (source == null) {
            waitFor(SelectionKey.OP_READ, 0);
            source = readDatagram(buffer);
        }
        return source;
    }

    // Use zero to check the socket without waiting
    SocketAddress pollReceive(ByteBuffer buffer, long timeoutMillis) throws IOException {
        if (timeoutMillis > 0 && !waitFor(SelectionKey.OP_READ, timeoutMillis)) {
            return null;
        }
        return readDatagram(buffer);
    }

    private SocketAddress readDatagram(ByteBuffer buffer) throws IOException {
        // Use enough space for a whole packet since UDP discards any bytes that do not fit
        buffer.clear();
        SocketAddress source = channel.receive(buffer);
        buffer.flip();
        return source;
    }

    private boolean waitFor(int operation, long timeoutMillis) throws IOException {
        socketKey.interestOps(operation);
        int ready = selector.select(timeoutMillis);
        selector.selectedKeys().clear();
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("Interrupted while waiting for the multicast socket");
        }
        return ready > 0;
    }

    private static void closeAfterFailure(Closeable resource, Exception failure) {
        try {
            resource.close();
        } catch (IOException cleanup) {
            failure.addSuppressed(cleanup);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            selector.close();
        } finally {
            channel.close();
        }
    }
}
