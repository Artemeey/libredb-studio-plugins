# NATS

`@libredb/provider-nats` reads what the JetStream of a NATS server stores: messages, key-value buckets, object stores and consumers.
It only reads: it publishes to seven subjects of the JetStream API and to no other, each of them a read, and it creates no consumer and acknowledges nothing.
It has been run against NATS 2.11.17, 2.14.11 and 2.15.4.
A server without JetStream has nothing to show, since a message of core NATS is gone once it is delivered.

## Connection fields

| Key | What it does |
|---|---|
| `host` | One server. The package stays with it and does not follow the other addresses a cluster names. |
| `port` | Default `4222`. The monitoring port and the WebSocket port do not speak the protocol the package speaks. |
| `user`, `password` | The user and its password, or a token in `password` where `user` is empty. |
| `privateKey` | The contents of a `.creds` file, or a user's NKEY seed, which starts with `SU`. No file is read. |
| `allowInsecureAuth` | Sends the sign-in without TLS to a host that is not this machine. |
| `jetstreamDomain` | The JetStream domain to ask, as on a leaf node. Empty for the server's own. |
| `inboxPrefix` | What the subjects of the answers start with, for a user who may not subscribe to `_INBOX.>`. |
| `tlsHandshake` | `after-greeting`, the default, or `first` for a server configured with `handshake_first`. |

A database, namespaces and a TLS server name are refused, since NATS has none of them or the package derives it.
Without a sign-in the connection is tried as it is, and a client certificate of the SSL settings can be the sign-in.

The sign-in is sent once, after every check of the connection: the server's greeting, its TLS and its certificate.
Where an SSL mode is set and the server offers no TLS, or the server needs TLS and no mode is set, the connection is refused and nothing of the sign-in is sent.
The same checks are made each time the package dials again.
A sign-in goes without TLS only to this machine, through an SSH tunnel, or with `allowInsecureAuth`.
A seed never leaves: it signs a text the server sends.

## The rights of the user

These subjects are enough for everything the package does, with a subscription to `_INBOX.>` or to the prefix of `inboxPrefix`:

| Publish to | For |
|---|---|
| `$JS.API.INFO` | the overview |
| `$JS.API.STREAM.LIST` | the tree |
| `$JS.API.STREAM.INFO.*` | every read of a stream, and its subjects |
| `$JS.API.STREAM.MSG.GET.*` | messages, one for each request |
| `$JS.API.DIRECT.GET.>` | messages in batches, and the values of a bucket |
| `$JS.API.CONSUMER.LIST.*` | consumers |

With a domain, `$JS.API` is `$JS.<domain>.API`.
A user of one stream gets the subjects that end in its name; the tree stays empty then, and the stream is named in the request.
Messages need both rights to read them, since the end of a batch is checked with a request for one message.
Test Connection names what the user may not read.

## What it supports

- The tree: streams, key-value buckets and object stores, each with its size, a stream with its number of messages; `sealed` stands beside those that are.
- A source: the configuration and the state of the stream, and its consumers, as the server states them.
- The editor: one JSON read request, below.
- Health, an overview of what the account uses of its limits, and the streams by size.
- Cancel stops a read and what it still asks. A read changes nothing, so nothing is left behind on the server.

A click on a stream reads its last 50 messages, and a click on a bucket or a store lists what it holds.
The menu of a stream also lists its subjects and its consumers.
Agent mode and MCP are closed: a row is a stored message with every byte it holds, and no reduced form of it has been reviewed.

## The read request

```json
{ "messages": { "stream": "ORDERS", "subject": "orders.eu.*", "from": "last", "limit": 100 } }
```

| Operation | Members | A row is |
|---|---|---|
| `messages` | `stream`, `subject`, `from`, `limit` | a message: its sequence, time, subject, data and headers |
| `subjects` | `stream`, `match`, `limit` | a subject with its number of messages |
| `consumers` | `stream`, `limit` | a consumer with how far it has come |
| `keys` | `bucket`, `match`, `limit` | a key with its last value and what the last change was |
| `history` | `bucket`, `key`, `limit` | a kept revision of the key, the oldest first |
| `objects` | `bucket`, `limit` | what the store says of an object, without its content |

A request has one operation, and only its first member is needed, with `key` for `history`.
`subject` and `match` take the wildcards of NATS, `*` for one part and `>` for all that follow.
`from` is `"first"`, `"last"`, `{"seq": 1200}` or `{"time": "2026-12-01T00:00:00Z"}`; `"last"` takes 50 messages where no `limit` is given.
A sequence keeps every digit, as a number or as a text.
`limit` is 1 to 10,000 rows of the whole result; without it, the pages of Studio are the only limit.

## What the values mean

- `encoding` is `utf8` where the bytes are text and `base64` where they are not; an empty value has none.
- A value longer than 256 KiB is cut there at a whole character, a notice counts the values that were cut, and `size` is always the whole size.
- A JSON value is shown as it was written, so its numbers keep their digits.
- `headers` are the sender's. A name that was sent more than once has a list. A header the server adds to its answer is not among them.
- `operation` of a key is `put`, `delete`, `purge`, or `expired` where the server left a mark for a value whose time was over.
- `modified` of an object is the time its description was stored.
- A key or an object whose name no request can carry, or whose description cannot be read, is shown with what is known, and a notice counts them.

## Reading while others write

A read of messages ends at the last sequence the stream had when it began, so a stream that is written to all the time has an end.
Each part goes on behind the last sequence read, so a message that stays in the stream is neither missed nor told twice, whatever others store or delete between two pages.
A message deleted before its page is read is not shown.
The last messages are counted: with `from` as `"last"`, messages stored during the search may be among them.

Where the stream allows direct reads, messages come in batches of up to 500; elsewhere each is a request of its own, 16 at once.
A direct read may be answered by a copy of the stream.
A replica can be behind, so the end of a batch is checked against the stream itself, and a batch that comes from a mirror is not used, since a mirror can have limits of its own.
`from` as `"last"` together with a `subject` needs direct reads.
Without them, `"last"` counts sequences, and a notice says where deleted messages make the result shorter.

"Load more" goes on from what the session holds: the last part of the four newest results, at most 32 MiB of them.
A page that is no longer held is refused, and the request has to be run again.

## Streams that store requests

A stream can be configured to take in the subjects of the JetStream API or of its answers, such as one on `>` or `$JS.API.>`.
Such a stream stores the package's requests, or the answers to them, as it stores those of every client.
A stream on `$JS.EVENT.ADVISORY.>` stores what the server tells of each request of the API, the package's among them.
This is the one way in which a read adds to what is on the server.
Test Connection names these streams, and a read of one ends where it was when the read began.
The server also counts requests: a request for one message that finds none is an API error in the figures of the account, so that number can grow with reads that work.

## Limits

- The tree and a list of consumers hold 10,000 entries and 64 MiB; the server lists at most 100,000 subjects or keys of a stream, and `match` narrows the list.
- In a cluster with a node down, the streams and consumers of that node are left out, and the count or a notice says so.
- One answer may take 32 MiB; of a message only the part that is shown is kept, so its size does not count.
- One page may take 256 MiB of answers; a lower `limit` reads less.
- A request may take 30 seconds or the statement timeout of the connection, whichever is shorter, and health and Test Connection 5.
- A session has at most two connections to the server, one for the editor and one for everything else.
- Below NATS 2.11 a message is read with a request of its own, and `from` takes no time. Test Connection says so.

## Measured against a live server

`bun run live:nats` starts each release the manifest names as tested, with a server for each form of sign-in, and checks the built bundle under Bun and under Node.js.
It reads while another client stores and deletes, stops reads at different moments over a connection with 20 ms each way, and compares the streams and consumers it read before and after.
With `-- 2.10.29` it checks what is refused below 2.11.
Its `--capture` option writes the answers the tests replay.
Not measured: Synadia Cloud and a server with an authorization callout.

## Security notes

- The sign-in is kept out of every message, in the form it was entered and in its encoded forms, also where the server repeats it.
- A row is what a client stored, so a secret written into a message, a key's value or a header is shown to everyone who may use the connection.
- A name that would be another subject, with a dot, a space, a wildcard or a line break where none belongs, is refused before anything is sent.
- Test Connection says where the server asks for no sign-in, or did not ask for the one that was given.
