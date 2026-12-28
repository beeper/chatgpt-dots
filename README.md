# ChatGPT Dots

A BridgeV2 bridge that connects your existing ChatGPT Dot to Beeper and Matrix.
It uses native Dot messaging, preserving the Dot's identity, memory and tools
rather than creating a replacement chatbot.

Experimental and not yet available as a released Beeper network. This project
is unofficial and unaffiliated with OpenAI. Changes to ChatGPT's undocumented
protocol can interrupt the connection.

## Features

- Text messages, including incoming Markdown formatting.
- Quoted replies and native reply threads in both directions.
- Emoji reactions in both directions, with one reaction per person per message.
- Images, files and videos in both directions (20 MiB outgoing limit; incoming files stream up to the homeserver media upload limit).
- Task cards whose titles and status update in place.
- Confirmation cards, single-choice requests and Dot option pickers as polls, with accept, decline and status commands as a fallback for confirmations.
- Incoming typing indicators.
- Read receipts in both directions, including chats read in ChatGPT.
- Separate Dot and account avatars, account profile refresh and session renewal.
- Full Dot chat history backfill from the first message when backfill is enabled.
- Recovery of messages received after linking, including across restarts.

The bridge connects one existing primary Dot in a personal account. It does not
import regular ChatGPT conversations. Groups, creating Dots,
voice notes and sending typing are
not supported. Some native message formats remain unsupported. See the
[setup guide](docs/README.md) to run a standalone instance.

When a Dot asks for confirmation, the card is a poll with the options ChatGPT
offers, such as Allow once, Allow this conversation, Always allow and Deny. Voting
sends that decision, and the poll ends once the request is answered anywhere or
expires. The card also includes a command such as
`!dots accept a1b2c3d4e5f6`. Send that command in the chat to accept, or use
`!dots decline a1b2c3d4e5f6` to decline. `!dots check a1b2c3d4e5f6` reads its
status. Tool approvals, such as letting the Dot use an app or download from a
site, also offer `!dots accept-conversation <code>` to allow that tool for the
rest of the ChatGPT conversation and `!dots accept-always <code>` to always
allow it, when ChatGPT offers those choices. No quoted reply is needed. Ordinary messages such as “Yes” stay chat
messages. A request with a single choice field and a question the Dot asks with
tappable options are polls too; voting sends the chosen option the way ChatGPT
does. Requests that need other form fields, several selections, sign-in,
location or verification direct you to ChatGPT. A decision with an uncertain outcome
is never automatically submitted again, including after a restart.

## Build

Use Go 1.27 and a C compiler. Linux and macOS are supported:

```sh
./build.sh
./chatgpt-dots --version
go vet -mod=readonly -tags goolm ./...
```

The build uses Go cryptography and CGO SQLite; no system libolm is required.
Sending HEIC or AVIF photos needs `heif-dec` and `heif-info` from libheif 1.18
or newer at runtime (`libheif-examples` on Debian 13, `libheif-tools` on Alpine).
A [Dockerfile](Dockerfile) is also provided. Keep configuration, databases and
credentials outside the checkout and container image.

## Security

ChatGPT sign-in provides credentials with broader account access, **not a
provider-enforced Dots-only grant**. The connector limits their use to
authentication, Dot discovery, verified Dot-room operations and metadata for
tasks attached to those rooms.

## Documentation

[Standalone setup](docs/README.md) · [Architecture](docs/architecture.md) ·
[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## License

[GNU AGPL v3.0](LICENSE). Copyright (c) 2026 Beeper.
Dependencies retain their own licenses; see
[third-party notices](THIRD_PARTY_NOTICES.md).
