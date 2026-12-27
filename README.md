# DCB HTTP API for PostgreSQL

A gateway that offers the [DCB HTTP API](https://github.com/dcb-events/dcb-http-api) for events in a PostgreSQL table.

> **Draft.** It implements version 0.1 of the specification, which may still change.

## Quick start

Building needs a Rust toolchain and a C compiler.

```bash
docker run --rm -d -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD=pw postgres:17
export DCB_HTTP_POSTGRES_URL=postgres://postgres:pw@127.0.0.1:5432/postgres
cargo run --release -- --allow-append
```

It listens on `http://127.0.0.1:8080`:

```bash
curl http://127.0.0.1:8080/append --json '{"events": [{"type": "CourseDefined", "tags": ["course:c1"], "data": "{}"}]}'
curl http://127.0.0.1:8080/read --json '{"backwards": true, "limit": 10}'
```

Without `--allow-append` the gateway only reads. It then changes nothing in the database, and does not start if the table is missing.

## Options

| Option | Environment variable | Default | |
| --- | --- | --- | --- |
| `--postgres` | `DCB_HTTP_POSTGRES_URL` | `postgres://postgres@127.0.0.1:5432/postgres` | Where the events are. Prefer the variable for URLs with a password. |
| `--postgres-ca` | `DCB_HTTP_POSTGRES_CA` | those the system trusts | PEM file of the authority that signed PostgreSQL's certificate |
| `--postgres-timeout` | `DCB_HTTP_POSTGRES_TIMEOUT` | `10` | Seconds to wait for an answer of PostgreSQL |
| `--postgres-poll-interval` | `DCB_HTTP_POSTGRES_POLL_INTERVAL` | `500` | Milliseconds between two looks for new events, for each subscription |

The [options of every gateway](https://github.com/dcb-events/dcb-http-api/tree/main/gateway#options-of-every-gateway) apply, too, such as `--listen` and `--token`.

TLS is used only with `sslmode=require` in the URL, and then the certificate is always checked. To keep the table in another schema, add `?options=-csearch_path%3Dmy_schema`.

## Security

The API exposes every event. Before you listen on anything but the loopback interface, set a token and put a reverse proxy with TLS in front, because the gateway itself speaks plain HTTP only.

## The table

PostgreSQL has no event store of its own, so the events live in the table `dcb_events`. It is the one [dcb-runtime](https://github.com/bwaidelich/dcb-runtime) uses for its PostgreSQL store. With `--allow-append`, the gateway creates it or adds the columns dcb-runtime does not have: `id`, `content_type`, `metadata` and `data_bytes`. Both can then work with the same table.

- **Position:** an identity column. Failed appends can leave gaps.
- **Appends** happen one at a time, under an advisory lock that dcb-runtime takes as well. Anything else that writes to the table has to take it, too. Otherwise readers can miss events, and conditions are not safe.
- **`data_bytes`** holds data that PostgreSQL cannot store as text: binary data, and text with the character U+0000. `data` is empty then.
- **U+0000** in types, tags, ids or metadata is rejected with `400`.
- **Size:** very long types and tags do not fit into the indexes, from roughly 2 kB on, and are rejected with `413`. A request can take up to 8 MiB.
- **Pages:** 100 events by default and at most 1000, fewer if they are large.

## Docker

Every [release](https://github.com/bwaidelich/dcb-http-api-postgres/releases) is published as an image for x86-64 and ARM:

```bash
docker run --rm -p 127.0.0.1:8080:8080 \
  -e DCB_HTTP_POSTGRES_URL=postgres://postgres:pw@host.docker.internal:5432/postgres ghcr.io/bwaidelich/dcb-http-api-postgres
```

On Linux, add `--add-host host.docker.internal:host-gateway` and let PostgreSQL listen on an address the container can reach.

To build it yourself, run `docker build -t dcb-http-api-postgres .`. The licences of everything in the image are in `/usr/share/doc/dcb-http-api-postgres`.

## Development

The conformance tests of the specification cover the gateway. Run them against a database whose events do not matter:

```bash
cargo run -- --allow-append &
node ../dcb-http-api/conformance/src/cli.js http://127.0.0.1:8080
```

The CI runs them against the Docker image, at the commit of the specification that `.github/workflows/ci.yml` names.

To release a version, set it in `Cargo.toml` and `Cargo.lock`, and publish a GitHub release with the tag `v` and that version, such as `v0.1.0`. A workflow then builds the image.

## Licence

[MIT](LICENSE)
