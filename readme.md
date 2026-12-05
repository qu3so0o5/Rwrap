# Rwrap

## Echo server benchmark

Build and run the Linux echo server (optional port, default `8080`):

```sh
cc -O2 -std=c11 -Wall -Wextra -Wpedantic examples/echo_server.c -o echo_server
./echo_server
```

In another terminal, build and run the benchmark client:

```sh
cc -O2 -std=c11 -Wall -Wextra -Wpedantic -pthread \
  examples/benchmark_client.c -o benchmark_client
./benchmark_client [host [port [seconds [clients [message_size]]]]]
```

For example, run a 10-second test with 8 concurrent clients sending 64-byte
messages:

```sh
./benchmark_client 127.0.0.1 8080 10 8 64
```

The client reports completed echo operations, payload throughput, and
round-trip latency (average, minimum, and maximum). It defaults to
`127.0.0.1:8080`, 10 seconds, 1 client, and 64-byte messages. Use a Linux
environment for both programs; the benchmark uses POSIX threads. Each client
sends the next message after receiving its echo, so increase the client count
to raise concurrent load. For example, use `8` clients and both `64`-byte and
`4096`-byte messages when checking throughput. Repeat each run and use native
Linux for performance comparisons; WSL is useful for functional checks but
isn't a reliable basis for comparing networking performance.