# PA4 Multicast File Sharing

## Project layout

- `src/` contains the Java sources
- `original_c_code/` contains the C starter for reference
- `share/` contains sample files for transfers

Run `make` with JDK 17 from the repository root to compile the sources into `build/`. To try the sender's input validation, run `java -cp build Sender share/descr.txt`.

## C starter and Java transport

Both versions use a one-second readiness check before reading a packet.

- **Network adapter.** C uses the OS default. Java picks an eligible IPv4 adapter and accepts an explicit adapter name for machines with several interfaces.
- **Receive result.** C returns the byte count. Java returns the packet's source address and exposes the byte count through `buffer.remaining()`.
- **Threading.** Use one thread per Java transport instance because it shares one selector for read and write readiness. Each sender or receiver can have its own instance.
- **Socket errors.** C prints an error and exits. Java throws an exception that the caller can handle.
