# Chat Server (Rust + mio)

A lightweight TCP chat server built with Rust and mio.

It supports:
- Non-blocking multi-client handling (single-threaded event loop)
- Room chat
- Private messaging
- ID-based routing for users and rooms (safe with duplicate names)
- A waiting lobby flow for new connections

## Features

- Event-driven server using `mio::Poll`
- Stable user IDs and room IDs
- Duplicate usernames allowed
- Duplicate room names allowed
- Commands for user discovery and room discovery
- Windows-friendly line endings in server responses

## Current Behavior

- New users connect with default name `anonymous`
- New users start in a lobby waiting area
- Lobby does not allow normal room chat messages
- Users must run `/join <room_id>` to enter a chat room

On connection, each user receives:
- Their user ID
- Name hint (`/name <username>`)
- Room list hint (`/rooms` + `/join <room_id>`)

## Commands

- `/name <new_name>`
  - Change display name (names are not unique)

- `/who`
  - List connected users as `user_id:username`

- `/rooms`
  - List rooms as `room_id:room_name (member_count)`

- `/mkroom <room_name>`
  - Create a new room (name can duplicate existing rooms)

- `/join <room_id>`
  - Join a room by unique room ID

- `/msg <user_id> <message>`
  - Send private message to a user by unique user ID

- `/quit`
  - Disconnect from server

## Message Routing Model

- Room chat routing uses `room_id`
- Private messaging routing uses `user_id`
- Display names are only presentation labels

This prevents ambiguity when multiple users share the same username or multiple rooms share the same name.

## Run

1. Build:

```bash
cargo build
```

2. Start server:

```bash
cargo run
```

Server listens on:
- `127.0.0.1:8080`

## Quick Manual Test

Use two terminals (or TCP clients) and connect to `127.0.0.1:8080`.

Suggested flow:
1. Client A: `/name alice`
2. Client B: `/name alice` (duplicate name intentionally)
3. Client A: `/rooms`
4. Client A: `/mkroom general`
5. Both: `/rooms`, then `/join <room_id>`
6. Send normal text messages
7. Use `/who`, then `/msg <user_id> hello`

## Notes

- The server uses non-blocking socket reads and drains reads until `WouldBlock`.
- Command messages are not broadcast as normal room chat text.
- Room join/leave emits system messages for affected rooms.
