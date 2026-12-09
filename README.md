# Reliable Multicast File Transfer

A Java sender distributes files to multiple receivers over IPv4 UDP multicast. Receivers that miss chunks or join late request only the missing ranges. The sender merges overlapping requests and multicasts repairs so one retransmission can serve several receivers.

McGill University · COMP 535 Computer Networks · Jeanette Hu and Stalbek Ulanbek uulu

## Demo: Recover dropped chunks

Build with `make` and generate a local binary test file:

```sh
dd if=/dev/urandom of=share/demo.bin bs=1024 count=78
```

Then run the following in three separate terminals on the same Mac. Start the receivers before the sender. These commands use the loopback adapter, `lo0`. On another OS, substitute the name of a multicast-capable adapter and use the same adapter for all three processes.

```sh
java -cp build Receiver --interface lo0 --id 1 --drop 20
java -cp build Receiver --interface lo0 --id 2
java -cp build Sender --interface lo0 share/descr.txt share/demo.bin
```

Receiver 1 logs which original chunks it drops, the ranges it requests, and which chunks it recovers. Receiver 2 receives the initial stream normally. Both verify the reconstructed files and print their SHA-256 hashes. Press Ctrl+C in the sender terminal when finished.

## How it works

1. The sender announces a session, sends each file's metadata, and streams the original chunks once.
2. Each receiver writes chunks directly to their offsets in a partial file and records arrivals in a bitmap.
3. After the first pass, receivers unicast requests for missing ranges. The sender merges overlapping ranges before multicasting the repairs.
4. The receiver checks the reassembled file's CRC32 before moving it to the output directory.

Stalbek's contributions include the Java multicast transport, shared packet codec, sender-side file metadata and checksums, initial multicast pass, and repair transmission. See the [design report](Report.md) for protocol tradeoffs and the original team test results.

## Prerequisites

- **JDK 17 or later**. **Make** is optional (see Build).

## Project Structure

- [`src/`](src/) contains the Java source code for the project.
    - `Sender.java`, `InitialTransfer.java`, `PendingRepairs.java`, `SourceFile.java`: the sender.
    - `Receiver.java`, `ReceiverSession.java`, `IncomingFile.java`: the receiver.
    - `Packets.java`: the packet format shared by both sides.
    - `MulticastTransport.java`: the UDP multicast socket shared by both sides.
- [`share/`](share/) contains [`descr.txt`](share/descr.txt) and holds the locally generated transfer fixtures.
- [`Makefile`](Makefile) compiles the Java sources into `build/`.

## Build

From the repository root, compile for Java 17.

```bash
make
```

Without Make (for example on Windows PowerShell), compile directly:
 
```powershell
javac --release 17 -d build (Get-ChildItem src\*.java).FullName
```
 
```bash
javac --release 17 -d build src/*.java
```

## Run the Sender

Multicast the sample text and binary files.

```bash
java -cp build Sender -c 1024 share/descr.txt share/demo.bin
```

The chunk size defaults to 1024 bytes. The sender prints the file metadata and CRC32 values, then sends one pass to `239.0.0.1:5000`. It announces the session and answers file info requests during and after the first pass. When the first pass ends, it multicasts any requested chunks with the repair flag set. Receivers send requests to the source address and UDP port of a sender packet. Press Ctrl+C to stop the sender. Pass `--interface <name>` to choose the network adapter.

After the first pass, the sender prints its original chunk count, payload bytes, control packets, elapsed time, and average chunks per second. It prints cumulative repair counts and payload bytes at the next announcement whenever the repair count changes.


## Run a Receiver
 
Start each receiver in its own terminal. Receivers can start before the sender or at any time while it is running.
 
```bash
java -cp build Receiver --id 1
```


| Option | Default | Meaning |
|---|---|---|
| `--id n` | `1` | Receiver ID. Shown as `[Rn]` in every log line and used for the output folder `received_files/receivern/`. Give each receiver on the same machine a different ID. |
| `--interface name` | auto | Network adapter to join the multicast group on. Choose the local adapter connected to the sender's LAN. |
| `--drop n` | off | Loss simulation: discard every original data chunk whose number + 1 is a multiple of `n` (chunks `n-1`, `2n-1`, ...). Repair chunks are never discarded. |
| `--out folder` | `received_files` | Parent folder for the receiver's output. |
 
The receiver joins `239.0.0.1:5000`, follows the first session it hears, and writes each chunk directly to `<name>.part` at its byte offset. Partial files go in `received_files/receiver<n>.parts/`, and verified files go in `received_files/receiver<n>/`. After the sender finishes its first pass, the receiver requests any missing chunks as `[start, end)` ranges by unicast to the sender, and the sender multicasts the repairs. When a file has every chunk, the receiver checks its CRC32 against the sender's, moves it to `received_files/receiver<n>/` under its real name, and prints its SHA-256. Once every file is saved, the receiver prints its statistics and exits. After a successful run, the empty `received_files/receiver<n>.parts/` folder is left in place and can be deleted.
 
Receiver log lines are timestamped. The important ones are:
 
- `Joined session ...`: when the receiver joined and which sender it follows.
- `Simulated loss: dropped original chunk ...`: chunks discarded by `--drop`.
- `Requesting repair for file #k ...: N chunk(s) missing, ranges [...]`: which chunks were missing and requested.
- `Recovered dropped chunk ... via repair`: a dropped chunk arriving as a repair.
- `Verifying ...: sender CRC32 ..., received CRC32 ... -> MATCH`: file-level validation.
- `Saved ... (SHA-256 ...)`: the verified file and its SHA-256.

The final statistics report files and bytes saved, time since joining, throughput (data packets per second and KB/s), chunks received as originals and as repairs, duplicates, simulated drops, corrupt packets (failed chunk CRC32), checksum failures, and requests sent.


## Reproducing the Test Scenarios
 
Run each command in a separate terminal from the repository root. Stop the sender with Ctrl+C between scenarios so each one starts a new session. To start from a clean output folder, delete `received_files/` first. Receivers exit on their own once every file is verified.


### 1. Basic Multicast Transfer
 
```bash
java -cp build Receiver --id 1
java -cp build Receiver --id 2
java -cp build Sender share/descr.txt share/demo.bin
```
 
Start both receivers first, then the sender. Each receiver prints `all N chunk(s) received`, a `MATCH` and `Saved` line for every file, and `All 2 file(s) verified and saved`.
 
### 2. File Integrity Verification
 
Run scenario 1, then compare the original and received files. The receivers already print the sender's CRC32 next to the received CRC32 and the SHA-256 of each saved file. To check independently:
 
```powershell
Get-FileHash share\descr.txt, received_files\receiver1\descr.txt, received_files\receiver2\descr.txt, share\demo.bin, received_files\receiver1\demo.bin, received_files\receiver2\demo.bin -Algorithm SHA256 | Select-Object Hash, @{Name='File'; Expression={Resolve-Path -Relative $_.Path}} | Format-Table -AutoSize
```
 
```bash
sha256sum share/descr.txt received_files/receiver*/descr.txt share/demo.bin received_files/receiver*/demo.bin
```
 
Every copy of a file must have the same hash as the original. `descr.txt` is the text file and `demo.bin` is the generated binary file.
 
### 3. Late Receiver
 
Generate a larger local fixture so the first pass lasts long enough to join partway through:

```sh
dd if=/dev/urandom of=share/large-demo.bin bs=1048576 count=128
```
 
```bash
java -cp build Receiver --id 1
java -cp build Sender share/descr.txt share/demo.bin share/large-demo.bin
java -cp build Receiver --id 2    # start a few seconds after the sender
```
 
Receiver 2's `Joined session` timestamp is later than receiver 1's. After the first pass, it prints `Requesting repair ... ranges [0,N)` for the chunks sent before it joined, then `MATCH`, `Saved`, and statistics showing both original and repaired chunks.
 
### 4. Packet Loss and Recovery
 
```bash
java -cp build Receiver --id 1 --drop 20
java -cp build Receiver --id 2
java -cp build Sender share/descr.txt share/demo.bin
```
 
Receiver 1 prints `Simulated loss: dropped original chunk 19`, `39` and `59` of the binary file, requests `[19,20) [39,40) [59,60)`, prints `Recovered dropped chunk ... via repair` for each one, and finishes with `(75 original, 3 via repair)` and `MATCH`.
 
### 5. Receiver Failure

Use the large fixture from scenario 3.
 
```bash
java -cp build Receiver --id 1
java -cp build Receiver --id 2
java -cp build Sender share/large-demo.bin
```
 
A few seconds after the sender starts, press Ctrl+C in receiver 2's terminal. The sender keeps sending and receiver 1 still finishes with `MATCH` and `Saved`. Optionally, run `java -cp build Receiver --id 2` again: it rejoins the same session as a late receiver, requests the chunks it missed, and finishes.
 
## Running Across Machines
 
Run the sender and receivers on machines connected to the same LAN. If a machine has several adapters (Wi-Fi, Ethernet, VPN or virtual adapters), use `--interface <name>` to select its adapter connected to that LAN. The name can differ between machines. Allow Java through the firewall on private networks, because receivers send repair requests to the sender by unicast. Some campus and public Wi-Fi networks block multicast.
 
We tested across a Windows PC and a MacBook. On our home network, multicast passed between Wi-Fi clients but not between Ethernet and Wi-Fi, so both machines used Wi-Fi:
 
```bash
java -cp build Receiver --id 1 --interface en0                                      # macOS
java -cp build Receiver --id 2 --interface wlan0                                    # Windows
java -cp build Sender --interface wlan0 share/descr.txt share/demo.bin     # Windows
```
 
Java's adapter names differ from the names in Windows settings (for example `wlan0` or `eth8`). To list them, run this in `jshell`:
 
```java
java.net.NetworkInterface.networkInterfaces().forEach(n -> { try { if (n.isUp()) System.out.println(n.getName() + "  ->  " + n.getDisplayName() + "  " + n.inetAddresses().toList()); } catch (Exception e) {} });
```
 
Virtual adapters such as VPNs or ZeroTier can be picked automatically, so pass `--interface` explicitly when testing across machines.


## Additional Notes

### Sender pacing on Windows
 
The sender paces data at about 4 MiB/s by sleeping between 16 KiB bursts. Windows wakes sleeping threads at roughly 15.6 ms intervals by default, so on Windows the measured first-pass rate is about 1,100 packets per second (about 1 MB/s). Transfers stay correct; large files only take longer.

### C starter and Java transport

Both versions use a one-second readiness check before reading a packet.

- **Network adapter.** C uses the OS default. Java picks an eligible IPv4 adapter and accepts an explicit adapter name for machines with several interfaces.
- **Receive result.** C returns the byte count. Java returns the packet's source address and exposes the byte count through `buffer.remaining()`.
- **Threading.** Use one thread per Java transport instance because it shares one selector for read and write readiness. Each sender or receiver can have its own instance.
- **Socket errors.** C prints an error and exits. Java throws an exception that the caller can handle.
