+++
title = "Encryption and TLS"
description = "Protect SACI to SACI traffic and data at rest with TLS or mutual TLS on the transport, AEAD codec framing, and field or payload encryption."
template = "page.html"
weight = 3
+++
# Encryption and TLS

SACI separates encryption into three layers you can turn on together or independently: transport TLS and mutual TLS between nodes, AEAD encryption around an encoded codec stream or message, and AEAD encryption of specific Arrow columns or whole batches before rows leave or enter a pipeline.

<div class="dgm animate-in">
    <div class="dgm-scroll"><svg viewBox="0 0 660 210" role="img" aria-labelledby="enc-t enc-d">
        <title id="enc-t">Three composable encryption layers between a sending SACI sink and a receiving SACI source</title>
        <desc id="enc-d">On the left, service A holds a RecordBatch inside a sink node. An optional node encrypt block seals chosen columns or the whole batch into AEAD envelopes. An optional codec encryption block seals the encoded byte stream or message. A transport tls block wraps the TCP, HTTP, OTLP, or peer socket in TLS or mutual TLS. On the right, service B reverses those layers in order: transport TLS unwraps the socket, the encrypted codec decrypts the bytes, and the source decrypt block restores the original Arrow columns.</desc>
        <g class="anim anim-1">
            <rect class="blk blk-data" x="0" y="30" width="196" height="136" rx="8"/>
            <rect class="hd hd-data" x="0" y="30" width="196" height="20" rx="8"/>
            <rect class="hd hd-data" x="0" y="42" width="196" height="8"/>
            <text class="t-lbl t-data" x="10" y="45">sink node</text>
            <rect class="row" x="10" y="60" width="176" height="26" rx="4"/>
            <text class="t-sm" x="18" y="77">1. plain RecordBatch</text>
            <rect class="row-r" x="10" y="92" width="176" height="26" rx="4"/>
            <text class="t-sm" x="18" y="109">2. encrypt fields/batch</text>
            <rect class="row-w" x="10" y="124" width="176" height="26" rx="4"/>
            <text class="t-sm" x="18" y="141">3. codec AEAD framing</text>
        </g>
        <g class="anim anim-2">
            <path class="arw arw-ctl" d="M196 98 H230" marker-end="url(#enc-c)"/>
            <rect class="blk blk-bnd" x="234" y="42" width="192" height="112" rx="8"/>
            <rect class="hd hd-bnd" x="234" y="42" width="192" height="20" rx="8"/>
            <rect class="hd hd-bnd" x="234" y="54" width="192" height="8"/>
            <text class="t-lbl t-bnd" x="244" y="57">transport TLS / mTLS</text>
            <text class="t-sm" x="244" y="88">rustls (aws-lc-rs)</text>
            <text class="t-sm" x="244" y="110">peer, tcp, http, otlp-*,</text>
            <text class="t-sm" x="244" y="128">postgresql, mariadb, nats</text>
            <path class="arw arw-ctl" d="M426 98 H460" marker-end="url(#enc-c)"/>
        </g>
        <g class="anim anim-3">
            <rect class="blk blk-data" x="464" y="30" width="196" height="136" rx="8"/>
            <rect class="hd hd-data" x="464" y="30" width="196" height="20" rx="8"/>
            <rect class="hd hd-data" x="464" y="42" width="196" height="8"/>
            <text class="t-lbl t-data" x="474" y="45">source node</text>
            <rect class="row-w" x="474" y="60" width="176" height="26" rx="4"/>
            <text class="t-sm" x="482" y="77">1. codec AEAD decrypt</text>
            <rect class="row-r" x="474" y="92" width="176" height="26" rx="4"/>
            <text class="t-sm" x="482" y="109">2. decrypt fields/batch</text>
            <rect class="row" x="474" y="124" width="176" height="26" rx="4"/>
            <text class="t-sm" x="482" y="141">3. original Arrow types</text>
        </g>
        <g class="anim anim-4">
            <path class="ln" d="M0 182 H660"/>
            <text class="t-sm" x="0" y="200">Every envelope stores its key_id so receivers decrypt older keys during a key rotation.</text>
        </g>
        <defs>
            <marker id="enc-c" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" orient="auto">
                <path d="M0 0 L8 4 L0 8 z" fill="var(--control-ink)"/>
            </marker>
        </defs>
    </svg>
    </div>
    <div class="dgm-key">
        <span class="k-data"><i></i> data encryption on nodes and codecs</span>
        <span class="k-boundary"><i></i> transport TLS boundary</span>
    </div>
</div>

The stock `server` build includes `crypto` (`saci::crypto`) and `tls` (`saci::tls`). A custom build omitting `crypto` still parses encryption blocks and rejects them during validation naming `--features crypto`.

## 1. Declare a keyring

Add a top-level `encryption` block naming the active key id and one or more 256-bit keys. Each `key` entry reads from `env`, `file`, `hex`, or `base64`.

```kdl,name=Top-level keyring with one active key and one retired key
encryption {
    algorithm "aes-256-gcm"
    active_key "k2"
    key id="k1" file="/etc/saci/keys/k1.key"
    key id="k2" env="SACI_KEY_K2"
}
```

`algorithm` defaults to `"aes-256-gcm"` and also accepts `"chacha20-poly1305"`. Every wire envelope carries the `key_id` that produced it, so a receiver holding both `k1` and `k2` decrypts batches written before a key rotation while encrypting new batches under `active_key`.

Each stream, each encrypted column of a batch and each message batch is sealed under its own data key, derived with HKDF-SHA256 from the keyring key and a random salt that the envelope carries. Nonces are counters under that key, so the keyring key never seals data directly and a nonce cannot repeat.

`/topology` omits keys, secrets, and key paths, and a `key` entry's `Debug` output redacts inline `hex` and `base64` material. A config written back with `to_kdl` keeps inline keys, so treat that text as a secret. A retryable error from a key provider, such as a key service outage, fails the read and can be retried. It is never reported as a corrupt record.

When loading from Rust with `ServiceBuilder`, `builder.key_provider(provider)` supplies keys programmatically and wins over a keyring built from KDL.

## 2. Encrypt a whole byte format

Add an `encryption` child block inside any `codec` node to wrap that codec's encoded bytes with AEAD framing.

```kdl,name=An encrypted Parquet codec
codec "orders_parquet" format="parquet" {
    encryption enabled=#true algorithm="aes-256-gcm"
}
```

When `enabled` is `#true`, stream writes and reads use `SACS` v2 chunked AEAD framing: a 25-byte header that holds a random 16-byte stream id, then one sealed chunk per frame. Each chunk binds the header, its chunk index, and a final flag (bit 31 of the frame length) as authenticated data, so reordering, splicing a chunk from another stream, or truncation is detected. Message writes and reads (`kafka`, `nats`, `tcp`, `udp`) seal each message batch in `SACI` v2 envelopes. Every message shares one constant AAD, so a message replayed, reordered, or moved to another topic or subject still decrypts. Version 1 streams and envelopes are refused. The underlying byte format (`csv`, `ndjson`, `parquet`, `avro`, or `arrow-ipc`) does not change.

A `file` sink that appends to an existing encrypted file starts a new stream after the old one, and a reader decrypts every stream in the file in order. A stream that ends before its final chunk fails the read with the byte offset where it stopped. Truncation is detected within a stream, not at a stream boundary: a file cut exactly after one of its streams reads as the streams before the cut. A `file` sink whose codec is encrypted is never rebuilt by [self-healing](@/service/operate/self-healing.md): a node-level `heal` block on it is refused. Any other sink with an encrypted codec is rebuilt as its connector allows.

Decrypted data can reach disk in two places:

- Reading an encrypted file decrypts the whole stream into an unlinked temporary file, which the format reader then reads.
- With `on_corrupt` other than `fail`, a corrupt record the format isolates from a decrypted file is stored decrypted in the dead letter store. A corrupt message keeps its sealed payload instead; one the format reports only after the next message or at the end of a window is stored with an empty payload and an error that starts with `payload withheld: `.

## 3. Encrypt fields or whole batches on a node

Use `encrypt` on a `sink` and `decrypt` on a `source` when data needs to stay encrypted inside row-oriented stores, across `channel` or `peer` links, or on selected columns only.

`mode "fields"` encrypts the listed columns in place while keeping every other column readable for routing, partitioning, or queries. `mode "payload"` serializes the whole `RecordBatch` as an Arrow IPC stream into a single column named `__saci_encrypted_payload`.

```kdl,name=Field-level encryption into a peer sink and decryption on the receiving source
// Sender service
sink "out" connector="peer" component="Order" {
    encrypt {
        mode "fields"
        fields "customer_email" "card_last4"
        encoding "binary"
    }
    config {
        connect "127.0.0.1:9700"
        tls {
            ca_file "/etc/saci/certs/ca.crt"
            cert_file "/etc/saci/certs/sender.crt"
            key_file "/etc/saci/certs/sender.key"
        }
        field "id" type="int64" nullable=#false
        field "customer_email" type="utf8" nullable=#false
        field "card_last4" type="utf8" nullable=#true
    }
}

// Receiver service
source "in" connector="peer" component="Order" {
    decrypt {
        mode "fields"
        fields "customer_email" "card_last4"
        encoding "binary"
    }
    config {
        bind "0.0.0.0:9700"
        tls {
            cert_file "/etc/saci/certs/receiver.crt"
            key_file "/etc/saci/certs/receiver.key"
            client_ca_file "/etc/saci/certs/ca.crt"
        }
        field "id" type="int64" nullable=#false
        field "customer_email" type="utf8" nullable=#false
        field "card_last4" type="utf8" nullable=#true
    }
}
```

Two rules make this composition transparent to workflows:

1. You declare the plain column types on both nodes. During build, `ServiceBuilder` rewrites the wire `field` definitions to `binary` (or `utf8` when `encoding="base64"`) for encrypted columns, or to `__saci_encrypted_payload` in `payload` mode, before constructing the underlying connector.
2. Field names are authenticated as AAD alongside the ciphertext, so swapping ciphertext between two encrypted columns fails decryption. A cell is bound to its column name, not its row, so moving a cell to another row of the same column is not detected. On decryption, values return with their exact original Arrow types and nullability.

For formats that carry text rather than raw binary bytes (such as `csv` or `ndjson`), set `encoding "base64"`. `EncryptingSink` and `DecryptingSource` also wrap outside connector self-healing, so a recreated sink or source after a reconnect continues encrypting and decrypting.

## 4. Enable transport TLS and mutual TLS

Connectors that speak TLS share `rustls` with the `aws-lc-rs` crypto provider and keep certificate verification on at all times. Handshakes offer the X25519MLKEM768 post-quantum hybrid key exchange first, then P-384, X25519 and P-256. The `peer` and `tcp` clients accept `tls` with `ca_file`, `cert_file`, `key_file`, `server_name`, and `use_platform_roots`. The OTLP sinks and pull sources accept `ca_file`, `cert_file`, `key_file`, and `use_platform_roots`, and refuse `server_name`: the url host must match the server certificate. The `http` client accepts `ca_file`, `cert_file`, and `key_file`. Server listeners accept `tls` with `cert_file`, `key_file`, and `client_ca_file`.

| Connector | Where TLS lives | Mutual TLS | Page |
|---|---|---|---|
| `peer` | `config.tls` on source and sink | `client_ca_file` + client `cert_file`/`key_file` | [Peer](@/service/connectors/peer.md) |
| `tcp` | `config.tls` on source and sink | `client_ca_file` + client `cert_file`/`key_file` | [TCP](@/service/connectors/tcp.md) |
| `http` / `http-listen` | `config.tls` (`cert_file`, `key_file`, optional `client_ca_file` on listener) | `client_ca_file` + client `cert_file`/`key_file` | [HTTP](@/service/connectors/http.md) |
| `otlp-metrics` / `otlp-logs` / `otlp-traces` | `config.tls` or `config.mode.tls` | `client_ca_file` + client `cert_file`/`key_file` | [OTLP metrics](@/service/connectors/otlp-metrics.md), [OTLP logs](@/service/connectors/otlp-logs.md), [OTLP traces](@/service/connectors/otlp-traces.md) |
| `postgresql` | `connection.sslmode`, `sslrootcert`, `sslcert`, `sslkey` | client cert + `verify-ca` / `verify-full` | [PostgreSQL](@/service/connectors/postgresql.md) |
| `mariadb` / MySQL | `connection.ssl_mode`, `ssl_ca` | TLS identity verification | [MariaDB](@/service/connectors/mariadb.md) |
| `nats` | `connection.tls { require tls_first root_certificates client_certificate client_key }` | `client_certificate` + `client_key` | [NATS](@/service/connectors/nats.md) |
| `s3` | HTTPS endpoint + `connection.encryption` (`sse_s3`, `sse_kms`, `sse_c`) | endpoint HTTPS | [S3](@/service/connectors/s3.md) |
| `turso` | `encryption.cipher` + `hexkey` (`aes256gcm`) | local page encryption | [Turso](@/service/connectors/turso.md) |

## 5. Validate and run an example

Validate any KDL file declaring encryption keys, codecs, or TLS blocks before starting `serve`. Runs the same on Linux, macOS and Windows (PowerShell):

```text
saci-service validate --config service.kdl --connectors-only
```

From a checkout, run the standalone `encrypted_pipelines` example showing peer mTLS alongside field-level AEAD and an encrypted Parquet file sink:

Linux/macOS:

```bash
cargo run -p saci --example encrypted_pipelines --features "crypto,connector-peer,connector-file,codec-parquet"
```

Windows (PowerShell):

```powershell
cargo run -p saci --example encrypted_pipelines --features "crypto,connector-peer,connector-file,codec-parquet"
```

That example starts a peer source and sink over ephemeral mTLS certificates, sends batches with selected encrypted fields and an encrypted Parquet file output, and exits 0 once the written records decrypt and match the input.

## Every key

### encryption

| Key | Type | Default | What it does |
|---|---|---|---|
| `algorithm` | `"aes-256-gcm"` or `"chacha20-poly1305"` | `"aes-256-gcm"` | default AEAD algorithm for codecs and nodes |
| `active_key` | string | required | key id used for new encryption |
| `key` | repeated block | at least one | keyring entries available to encrypt and decrypt |

### encryption.key

| Key | Type | Default | What it does |
|---|---|---|---|
| `id` | string | required | key identifier (`1..=64` UTF-8 bytes) written into envelopes |
| `env` | string | none | environment variable holding 64 hex chars or base64 key material |
| `file` | string | none | file holding raw 32 bytes, 64 hex chars, or base64 key material |
| `hex` | string | none | 64-character hex string |
| `base64` | string | none | base64-encoded 32-byte key |

Set one and only one of `env`, `file`, `hex`, or `base64` on each `key`.

### codec.encryption

| Key | Type | Default | What it does |
|---|---|---|---|
| `enabled` | bool | `#true` | wrap this codec in AEAD encryption |
| `algorithm` | string | service default | override `"aes-256-gcm"` or `"chacha20-poly1305"` |
| `active_key` | string | service default | override active `key` id for writes |

### sink.encrypt and source.decrypt

| Key | Type | Default | What it does |
|---|---|---|---|
| `mode` | `"fields"` or `"payload"` | `"fields"` when `fields` is set | encrypt listed columns individually or the full batch as one IPC payload column |
| `fields` | string or list | required in `"fields"` mode | column names to encrypt or decrypt (comma-separated string or list) |
| `encoding` | `"binary"` or `"base64"` | `"binary"` | wire column encoding |
| `algorithm` | string | service default | override `"aes-256-gcm"` or `"chacha20-poly1305"`; `sink.encrypt` only |
| `active_key` | string | service default | `sink.encrypt` only; override active `key` id |

### tls (client connectors)

The full set below is what `peer` and `tcp` take. The OTLP sinks and pull sources take every key but
`server_name`; the `http` client takes `ca_file`, `cert_file`, and `key_file`.

| Key | Type | Default | What it does |
|---|---|---|---|
| `ca_file` | string | none | PEM bundle of trusted CA certificates |
| `cert_file` | string | none | client certificate chain PEM for mutual TLS; pairs with `key_file` |
| `key_file` | string | none | client private key PEM; pairs with `cert_file` |
| `server_name` | string | derived from `connect` | `peer` and `tcp` only: SNI and hostname/IP override |
| `use_platform_roots` | bool | `#true` | keep OS platform trust roots alongside `ca_file`; `#false` trusts `ca_file` alone |

### tls (server listeners)

| Key | Type | Default | What it does |
|---|---|---|---|
| `cert_file` | string | required | server certificate chain PEM |
| `key_file` | string | required | server private key PEM |
| `client_ca_file` | string | none | PEM bundle of client CAs to require mutual TLS |

## When it refuses to start

| Message | What to change |
|---|---|
| `... was built without the 'crypto' feature; rebuild with --features crypto` | enable `crypto` (or use `server`) |
| `encryption: at least one 'key' entry is required` | add at least one `key` child inside `encryption` |
| `encryption: active_key '{id}' is not declared in 'key' entries` | declare that `id`, or change `active_key` |
| `encryption: duplicate key id '{id}'` | give each `key` a distinct `id` |
| `encryption.key '{id}': specify exactly one of 'env', 'file', 'hex', or 'base64'` | set a single key source |
| `source ... decrypt: 'active_key' is not allowed on source decrypt` | remove `active_key` from `source.decrypt` (reads `key_id` from envelopes) |
| `source ... decrypt: 'algorithm' is not allowed on source decrypt` | remove `algorithm` from `source.decrypt` (reads the algorithm from envelopes) |
| `... 'fields' cannot be set when mode="payload"` | drop `fields`, or set `mode "fields"` |
| `HttpListenSource config.tls['ca_file'] is not a listener key: ...` | use `client_ca_file` for mTLS on a listener |

## Next

- [Workflows and links](@/service/config/workflows.md) for node syntax in a workflow graph.
- [Peer](@/service/connectors/peer.md) and [TCP](@/service/connectors/tcp.md) for SACI to SACI streaming links.
- [Formats](@/service/formats/_index.md) for byte codecs.
- [Crates and features](@/library/reference/crates.md) for the `crypto` and `tls` Cargo features and Rust API modules.
