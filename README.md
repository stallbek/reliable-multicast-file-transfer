# PA4 Multicast File Sharing

PA4 is a Java project for reliably distributing files to multiple receivers over IPv4 multicast.

## Prerequisites

- **JDK 17** and **Make** to build the Java sources.
- **Git LFS** to download the CSV datasets in `share/`.

## Project Structure

- [`src/`](src/) contains the sender, initial transfer, source file reader, shared packet codec, and Java multicast transport.
- [`original_c_code/`](original_c_code/) contains the reference C starter.
- [`share/`](share/) contains sample transfer files and [`descr.txt`](share/descr.txt).
- [`Makefile`](Makefile) compiles the Java sources into `build/`.

## Build & Run

From the repository root, compile with JDK 17.

```bash
make
```

Multicast the sample text and binary files.

```bash
java -cp build Sender -c 1024 share/descr.txt share/illustration.jpeg
```

The chunk size defaults to 1024 bytes. The sender prints the file metadata and CRC32 values, then sends one pass to `239.0.0.1:5000`. It announces the session and answers file info requests during and after the first pass. When the first pass ends, it multicasts any requested chunks with the repair flag set. Receivers send requests to the source address and UDP port of a sender packet. Press Ctrl+C to stop the sender. Pass `--interface <name>` to choose the network adapter.

After the first pass, the sender prints its original chunk count, payload bytes, control packets, elapsed time, and average chunks per second. It prints cumulative repair counts and payload bytes at the next announcement whenever the repair count changes.

## Additional Notes

## C starter and Java transport

Both versions use a one-second readiness check before reading a packet.

- **Network adapter.** C uses the OS default. Java picks an eligible IPv4 adapter and accepts an explicit adapter name for machines with several interfaces.
- **Receive result.** C returns the byte count. Java returns the packet's source address and exposes the byte count through `buffer.remaining()`.
- **Threading.** Use one thread per Java transport instance because it shares one selector for read and write readiness. Each sender or receiver can have its own instance.
- **Socket errors.** C prints an error and exits. Java throws an exception that the caller can handle.
