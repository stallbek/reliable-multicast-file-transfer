# PA4 Multicast File Sharing

PA4 is a Java 17 project for reliably distributing files to multiple receivers over IPv4 multicast. The current version includes the translated multicast transport and sender input validation.

## Prerequisites

- **JDK 17** and **Make** to build the Java sources.
- **Git LFS** to download the CSV datasets in `share/`.
- **C toolchain** (optional) to compile the reference C source.

## Project Structure

- [`src/`](src/) contains `Sender.java` and `MulticastTransport.java`.
- [`original_c_code/`](original_c_code/) contains the reference C starter.
- [`share/`](share/) contains sample transfer files and [`descr.txt`](share/descr.txt).
- [`Makefile`](Makefile) compiles the Java sources into `build/`.

## Build & Run

From the repository root, compile with JDK 17.

```bash
make
```

Run the sender's input validation on the sample text and binary files.

```bash
java -cp build Sender -c 1024 share/descr.txt share/illustration.jpeg
```

The chunk size defaults to 1024 bytes. The sender currently prints the validated inputs. Multicast transfer and the receiver command are upcoming milestones.

## C starter and Java transport

Both versions use a one-second readiness check before reading a packet.

- **Network adapter.** C uses the OS default. Java picks an eligible IPv4 adapter and accepts an explicit adapter name for machines with several interfaces.
- **Receive result.** C returns the byte count. Java returns the packet's source address and exposes the byte count through `buffer.remaining()`.
- **Threading.** Use one thread per Java transport instance because it shares one selector for read and write readiness. Each sender or receiver can have its own instance.
- **Socket errors.** C prints an error and exits. Java throws an exception that the caller can handle.
