# kafka-odin [![Lint](https://github.com/denisbytes/kafka-odin/actions/workflows/lint.yml/badge.svg)](https://github.com/denisbytes/kafka-odin/actions/workflows/lint.yml) [![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

`kafka-odin` is a pure Odin Kafka client, structured after [segmentio/kafka-go](https://github.com/segmentio/kafka-go).
The public surface mirrors `kafka-go`'s `Conn`, `Reader`, `Writer`, `Dialer`, and `Client` so that programs and
tests can be translated 1:1 from Go to idiomatic Odin.

## Motivations

`kafka-odin` exists to provide Odin programs with a first-class Kafka client. The Go ecosystem already has
`kafka-go`, a well-designed library that is easy to read, easy to test, and built directly on top of the
Kafka wire protocol with no C dependencies. We follow the same shape in Odin: a low-level `Conn` that wraps
a TCP socket and speaks the Kafka protocol, and a higher-level `Reader` and `Writer` that compose on top
of it. The intent is for someone familiar with `kafka-go` to feel immediately at home.

## Kafka versions

`kafka-odin` is tested against Kafka 2.7.0, 2.8.1, and 3.7.0, matching the test matrix of the upstream
`kafka-go` library. Newer features defined in later Kafka API versions may not yet be implemented.

## Odin versions

`kafka-odin` requires `odin version dev-2026-04-nightly:a896fb2` or later.

## Connection

The `Conn` type is the core of the `kafka` package. It wraps a raw network connection to expose a
low-level API to a Kafka server.

```odin
// to produce messages
topic := "my-topic"
partition := 0

conn, err := kafka.dial_leader(context.background(), .Tcp, "localhost:9092", topic, partition)
if err != .None do log.fatalf("failed to dial leader: %v", err)

kafka.conn_set_write_deadline(conn, time.now() + 10 * time.Second)
_, err = kafka.conn_write_messages(conn,
    kafka.Message{value = transmute([]u8)string("one!")},
    kafka.Message{value = transmute([]u8)string("two!")},
    kafka.Message{value = transmute([]u8)string("three!")},
)
if err != .None do log.fatalf("failed to write messages: %v", err)

kafka.conn_close(conn) or_else log.fatal("failed to close conn")
```

```odin
// to consume messages
topic := "my-topic"
partition := 0

conn, err := kafka.dial_leader(context.background(), .Tcp, "localhost:9092", topic, partition)
if err != .None do log.fatalf("failed to dial leader: %v", err)

kafka.conn_set_read_deadline(conn, time.now() + 10 * time.Second)
batch := kafka.conn_read_batch(conn, 10_000, 1_000_000) // fetch 10KB min, 1MB max

buf := make([]u8, 10_000) // 10KB max per message
defer delete(buf)
for {
    n, err := kafka.batch_read(batch, buf)
    if err != .None do break
    fmt.println(string(buf[:n]))
}

kafka.batch_close(batch) or_else log.fatal("failed to close batch")
kafka.conn_close(conn) or_else log.fatal("failed to close connection")
```

Because it is low level, the `Conn` type turns out to be a great building block for higher level
abstractions, like the `Reader` for example.

## Reader

A `Reader` makes it simpler to implement the typical use case of consuming from a single topic-partition
pair. A `Reader` also automatically handles reconnections and offset management, and exposes an API that
supports asynchronous cancellations and timeouts using kafka-odin's `Context`.

Note that it is important to call `reader_close` on a `Reader` when a process exits. The kafka server
needs a graceful disconnect to stop it from continuing to attempt to send messages to the connected
clients.

```odin
// make a new reader that consumes from topic-A, partition 0, at offset 42
r := kafka.reader_make(kafka.Reader_Config{
    brokers   = {"localhost:9092", "localhost:9093", "localhost:9094"},
    topic     = "topic-A",
    partition = 0,
    max_bytes = 10_000_000, // 10MB
})
kafka.reader_set_offset(r, 42)

for {
    m, err := kafka.reader_read_message(r, context.background())
    if err != .None do break
    fmt.printfln("message at offset %d: %s = %s", m.offset, string(m.key), string(m.value))
}

kafka.reader_close(r) or_else log.fatal("failed to close reader")
```

### Consumer Groups

`kafka-odin` also supports Kafka consumer groups including broker managed offsets. To enable consumer
groups, simply specify the `group_id` in the `Reader_Config`.

`reader_read_message` automatically commits offsets when using consumer groups.

### Explicit Commits

`kafka-odin` also supports explicit commits. Instead of calling `reader_read_message`, call
`reader_fetch_message` followed by `reader_commit_messages`.

### Managing Commits

By default, `reader_commit_messages` will synchronously commit offsets to Kafka. For improved performance,
you can instead periodically commit offsets to Kafka by setting `commit_interval` on the `Reader_Config`.

## Writer

To produce messages to Kafka, a program may use the low-level `Conn` API, but the package also provides a
higher level `Writer` type which is more appropriate to use in most cases as it provides additional
features:

- Automatic retries and reconnections on errors.
- Configurable distribution of messages across available partitions.
- Synchronous or asynchronous writes of messages to Kafka.
- Asynchronous cancellation using contexts.
- Flushing of pending messages on close to support graceful shutdowns.
- Creation of a missing topic before publishing a message.

```odin
// make a writer that produces to topic-A, using the least-bytes distribution
w := kafka.Writer{
    addr     = kafka.tcp("localhost:9092", "localhost:9093", "localhost:9094"),
    topic    = "topic-A",
    balancer = kafka.Least_Bytes{},
}

err := kafka.writer_write_messages(&w, context.background(),
    kafka.Message{key = transmute([]u8)string("Key-A"), value = transmute([]u8)string("Hello World!")},
    kafka.Message{key = transmute([]u8)string("Key-B"), value = transmute([]u8)string("One!")},
    kafka.Message{key = transmute([]u8)string("Key-C"), value = transmute([]u8)string("Two!")},
)
if err != .None do log.fatalf("failed to write messages: %v", err)

kafka.writer_close(&w) or_else log.fatal("failed to close writer")
```

### Compatibility with other clients

#### Sarama

If you are migrating from Sarama and need the same algorithm for message partitioning, you can either use
the `kafka.Hash` balancer or the `kafka.Reference_Hash` balancer.

#### librdkafka and confluent-kafka-go

Use the `kafka.Crc32_Balancer` to get the same behaviour as librdkafka's default `consistent_random`
partition strategy.

#### Java

Use the `kafka.Murmur2_Balancer` to get the same behaviour as the canonical Java client's default
partitioner.

### Compression

Compression can be enabled on the `Writer` by setting the `compression` field:

```odin
w := kafka.Writer{
    addr        = kafka.tcp("localhost:9092"),
    topic       = "topic-A",
    compression = .Snappy,
}
```

The `Reader` will determine if the consumed messages are compressed by examining the message attributes.

## TLS Support

For a bare `Conn` or in the `Reader`/`Writer` configs you can specify a dialer option for TLS support. If
the `tls` field is `nil`, it will not connect with TLS.

## SASL Support

You can specify an option on the `Dialer` to use SASL authentication. The `Dialer` can be used directly to
open a `Conn` or it can be passed to a `Reader` or `Writer` via their respective configs. If the
`sasl_mechanism` field is `nil`, it will not authenticate with SASL.

### SASL Authentication Types

#### Plain

```odin
mechanism := plain.Mechanism{
    username = "username",
    password = "password",
}
```

#### SCRAM

```odin
mechanism, err := scram.mechanism(.Sha512, "username", "password")
if err != .None do panic("could not build SCRAM mechanism")
```

## Logging

For visibility into the operations of the `Reader`/`Writer` types, configure a logger on creation.

## Testing

Subtle behavior changes in later Kafka versions have caused some historical tests to break. If you are
running against Kafka 2.3.1 or later, exporting `KAFKA_SKIP_NETTEST=1` will skip those tests.

Run Kafka locally in docker:

```bash
docker compose up -d
```

Run tests:

```bash
KAFKA_VERSION=3.7.0 \
  KAFKA_SKIP_NETTEST=1 \
  KAFKA_BROKERS=localhost:9092 \
  make test
```
