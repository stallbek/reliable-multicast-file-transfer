# Reliable Multicast File Transfer

Send a file once over UDP multicast and let multiple receivers recover independently if packets go missing. The sender combines overlapping repair requests, so a single retransmission can fill gaps for several receivers.

Built by Jeanette Hu and Stalbek Ulanbek uulu.

## Quick demo

With JDK 17 or later, run these commands from the repository root to build and generate a sample payload:

```sh
make
mkdir -p .demo
dd if=/dev/urandom of=.demo/payload.bin bs=1024 count=78
```

Open two receiver terminals and one sender terminal. Start the receivers first:

```sh
java -cp build Receiver --interface lo0 --id 1
java -cp build Receiver --interface lo0 --id 2
java -cp build Sender --interface lo0 README.md .demo/payload.bin
```

`lo0` is the macOS loopback interface. On other systems, choose the same multicast-capable interface for all three processes. Both receivers verify the files and print their SHA-256 hashes before exiting. Press Ctrl+C to stop the sender. To watch repairs happen live, add `--drop 20` to one receiver.

## How it works

1. The sender announces a session, shares file metadata, and multicasts the original chunks once.
2. Each receiver writes chunks directly to their offsets in a partial file and records arrivals in a bitmap.
3. Receivers send unicast requests for missing ranges after the first pass. The sender merges overlapping requests and multicasts the repairs.
4. The receiver verifies the reassembled file against the sender's CRC32 before moving it to the output directory.

## Command options

| Command | Option | Default and behavior |
| --- | --- | --- |
| Sender | `-c bytes` | 1,024 bytes per data chunk |
| Sender, receiver | `--interface name` | Automatically selects an interface unless specified |
| Receiver | `--id n` | Defaults to 1. Give each local receiver a unique ID. |
| Receiver | `--out directory` | Writes verified files under `received_files/receiver<n>/` by default |
| Receiver | `--drop n` | Off by default. Drops every nth original chunk to demonstrate recovery. |

The sender uses multicast group `239.0.0.1:5000`. For a transfer across machines, use interfaces on the same multicast-capable LAN.

Stalbek's contributions include the Java multicast transport, shared packet codec, file metadata and checksums, the initial send pass, and repair transmission. See the [protocol design](DESIGN.md) for packet flow, repair timing, and file integrity.
