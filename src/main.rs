    use mio::{Events, Interest, Poll, Token};
    use mio::net::{TcpListener, TcpStream};

    use std::collections::{HashMap, HashSet};
    use std::io::{Read, Write};

    const SERVER: Token = Token(0);// Token for the server socket, clients will start from Token(1) and increment for each new client.
    const LOBBY_ROOM_ID: u64 = 1;

    struct Room {
        id: u64,
        name: String,
        members: HashSet<Token>,
    }

    struct Client{
        id: u64,
        socket : TcpStream,
        buffer: Vec<u8>,
        username: String,
        room_id: u64,
    }

    fn main() -> std::io::Result<()> {
        let mut poll = Poll::new()?;// Create a new Poll instance to monitor events.
        let mut events = Events::with_capacity(128);// Create an Events instance to store the events that are ready.

        let addr = "127.0.0.1:8080".parse().unwrap();// Define the address and port for the server to listen on.
        let mut server = TcpListener::bind(addr)?;// Create a new TCP listener bound to the specified address.

        poll.registry().register(&mut server, SERVER, Interest::READABLE)?;// Register the server socket with the poll instance to monitor for readability (incoming connections).

        let mut unique_token = 1;// Initialize a unique token counter for clients, starting from 1 since 0 is reserved for the server.
        let mut unique_client_id: u64 = 1;
        let mut unique_room_id: u64 = LOBBY_ROOM_ID + 1;
        let mut clients: HashMap<Token, Client> = HashMap::new();// Create a HashMap to store client connections, mapping from Token to Client.
        let mut rooms: HashMap<u64, Room> = HashMap::new();// Create a HashMap to manage chat rooms, mapping from room id to room state.
        rooms.insert(
            LOBBY_ROOM_ID,
            Room {
                id: LOBBY_ROOM_ID,
                name: "lobby".to_string(),
                members: HashSet::new(),
            },
        );

        println!("Chat server running on 127.0.0.1:8080");

        loop {
            poll.poll(&mut events, None)?;// Wait for events to occur, blocking until at least one event is ready.

            for event in events.iter() {// Iterate over the events that are ready.
                match event.token() {// Match the token of the event to determine if it's the server or a client.
                    SERVER => {// If the event is for the server, it means there are incoming connections to accept.
                        // Accept all pending connections
                        loop {// Continuously accept incoming connections until there are no more to accept.
                            match server.accept() {// Attempt to accept a new connection.
                                Ok((mut stream, addr)) => {// If a connection is accepted successfully, we get a TcpStream and the client's address.
                                    let token = Token(unique_token);// Create a new token for the client using the unique token counter.
                                    unique_token += 1;// Increment the unique token counter for the next client.
                                    let client_id = unique_client_id;
                                    unique_client_id += 1;

                                    stream.set_nodelay(true)?;// Send small chat messages immediately.

                                    poll.registry().register(
                                        &mut stream,
                                        token,
                                        Interest::READABLE,
                                    )?;// Register the new client stream with the poll instance to monitor for readability (incoming messages).

                                    clients.insert(token, Client { id: client_id, socket: stream, buffer: Vec::new(), username: "anonymous".into(), room_id: LOBBY_ROOM_ID });// Add the new client stream to the clients HashMap, associating it with its token.
                                    if let Some(lobby) = rooms.get_mut(&LOBBY_ROOM_ID) {
                                        lobby.members.insert(token);
                                    }

                                    let welcome = format!(
                                        "[system] Welcome! Your default name is anonymous.\r\n[system] Set your name with: /name <username>\r\n[system] Your user id is {}\r\n[system] You are in lobby. Use /rooms to list rooms and /join <room_id> to enter one.\r\n",
                                        client_id
                                    );
                                    send_to_client(token, &welcome, &mut clients);

                                    let mut room_entries: Vec<String> = rooms
                                        .values()
                                        .map(|r| format!("{}:{} ({} users)", r.id, r.name, r.members.len()))
                                        .collect();
                                    room_entries.sort();
                                    let rooms_info = format!("[system] rooms => {}\r\n", room_entries.join(", "));
                                    send_to_client(token, &rooms_info, &mut clients);
                                
                                    println!("Client connected: {}", addr);
                                }
                                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {// If there are no more connections to accept, we break out of the loop.
                                    break;
                                }
                                Err(e) => return Err(e),// If there is an error other than WouldBlock, we return the error.
                            }
                        }
                    }

                    token => {// If the event is for a client, it means there is data to read from that client.
                        let mut disconnected = false;// Flag to track if the client has disconnected.
                        let mut temp_buffer = [0; 1024]; // Buffer to read data from the client.
                        let mut pending_messages: Vec<String> = Vec::new();

                        if let Some(stream) = clients.get_mut(&token) 
                        {// Get the TcpStream for the client associated with the token.
                            loop {
                                match stream.socket.read(&mut temp_buffer) {// Attempt to read data from the client stream into the buffer.
                                    Ok(0) => {// If read returns 0, it means the client has disconnected.
                                        disconnected = true;
                                        break;
                                    }
                                    Ok(n) => {// If data is read successfully, we convert it to a string and print it.

                                        stream.buffer.extend_from_slice(&temp_buffer[..n]);// Append the read data to the client's buffer.

                                        while let Some(pos) = stream
                                            .buffer
                                            .iter()
                                            .position(|&b| b == b'\n' || b == b'\r')
                                        {// Check if there is a complete message (ending with a newline) in the buffer.
                                            let line = stream.buffer.drain(..=pos).collect::<Vec<u8>>();// Extract the complete message from the buffer.
                                            let message = String::from_utf8_lossy(&line).trim().to_string();//

                                            if !message.is_empty() {
                                                pending_messages.push(message);
                                            }
                                        }
                                    }
                                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                        // Non-blocking socket has no more data right now.
                                        break;
                                    }
                                    Err(e) => {
                                        eprintln!("Error reading from client: {}", e);
                                        disconnected = true;// If there is an error other than WouldBlock, we mark the client as disconnected.
                                        break;
                                    }
                                }
                            }
                        }

                        for message in pending_messages {
                            handle_message(token, message, &mut clients, &mut rooms, &mut unique_room_id);// Handle the message from the client, which may involve broadcasting it to other clients in the same room.
                        }

                         if disconnected {// If the client has disconnected, we remove it from the clients HashMap and print a message.
                            if let Some(client) = clients.remove(&token) {
                                println!("Client disconnected: {}", client.socket.peer_addr().unwrap());
                                if let Some(room) = rooms.get_mut(&client.room_id) {
                                    room.members.remove(&token);// Remove the client token from the room it was in.
                                }
                                println!("Client {} disconnected", client.username);
                            }
                        }
                    }
            }
        }
    }
}

fn broadcast_room(room_id: u64, text: &str, clients: &mut HashMap<Token, Client>, rooms: &HashMap<u64, Room>) {
    let recipients: Vec<Token> = rooms
        .get(&room_id)
        .map(|room| room.members.iter().copied().collect())
        .unwrap_or_default();

    for token in recipients {
        if let Some(client) = clients.get_mut(&token) {
            let _ = client.socket.write_all(text.as_bytes());
        }
    }
}

fn send_to_client(token: Token, text: &str, clients: &mut HashMap<Token, Client>) {
    if let Some(client) = clients.get_mut(&token) {
        let _ = client.socket.write_all(text.as_bytes());
    }
}

fn handle_message(
    sender: Token,
    msg: String,
    clients: &mut HashMap<Token, Client>,
    rooms: &mut HashMap<u64, Room>,
    next_room_id: &mut u64,
) {
    if msg.starts_with("/") {
        handle_command(sender, &msg, clients, rooms, next_room_id);
        return;
    }

    let (username, sender_id, room_id) = {// Get the username and room of the sender client.
        let c = &clients[&sender];
        (c.username.clone(), c.id, c.room_id)
    };

    if room_id == LOBBY_ROOM_ID {
        send_to_client(
            sender,
            "[system] Lobby is waiting area only. Use /rooms then /join <room_id> to chat.\r\n",
            clients,
        );
        return;
    }

    let full_msg = format!("{}#{}: {}\r\n", username, sender_id, msg); // Format the message to include the sender identity.
    broadcast_room(room_id, &full_msg, clients, rooms);
}

fn handle_command(
    sender: Token,
    cmd: &str,
    clients: &mut HashMap<Token, Client>,
    rooms: &mut HashMap<u64, Room>,
    next_room_id: &mut u64,
) {

    let parts: Vec<&str> = cmd.split_whitespace().collect();// Split the command into parts based on whitespace.

    match parts[0] {
        "/who" => {
            let mut entries: Vec<String> = clients
                .values()
                .map(|c| format!("{}:{}", c.id, c.username))
                .collect();
            entries.sort();
            let response = if entries.is_empty() {
                "[system] No connected users.\r\n".to_string()
            } else {
                format!("[system] users => {}\r\n", entries.join(", "))
            };
            send_to_client(sender, &response, clients);
        }

        "/rooms" => {
            let mut entries: Vec<String> = rooms
                .values()
                .map(|r| format!("{}:{} ({} users)", r.id, r.name, r.members.len()))
                .collect();
            entries.sort();
            let response = if entries.is_empty() {
                "[system] No rooms available.\r\n".to_string()
            } else {
                format!("[system] rooms => {}\r\n", entries.join(", "))
            };
            send_to_client(sender, &response, clients);
        }

        "/mkroom" => {
            if parts.len() < 2 {
                send_to_client(sender, "[system] Usage: /mkroom <room_name>\r\n", clients);
                return;
            }

            let room_name = cmd.splitn(2, ' ').nth(1).map(str::trim).unwrap_or("");
            if room_name.is_empty() {
                send_to_client(sender, "[system] Usage: /mkroom <room_name>\r\n", clients);
                return;
            }

            let new_id = *next_room_id;
            *next_room_id += 1;
            rooms.insert(
                new_id,
                Room {
                    id: new_id,
                    name: room_name.to_string(),
                    members: HashSet::new(),
                },
            );
            let response = format!("[system] Room created: {}:{}\r\n", new_id, room_name);
            send_to_client(sender, &response, clients);
        }

        "/name" => {
            if let Some(name) = parts.get(1){
                if let Some(client) = clients.get_mut(&sender) {
                    client.username = name.to_string();// Update the client's username.                
                }
                send_to_client(sender, "[system] Name updated.\r\n", clients);
            } else {
                send_to_client(sender, "[system] Usage: /name <new_name>\r\n", clients);
            }
        }

        "/join" => {
            if let Some(target_room_id_str) = parts.get(1){
                let target_room_id: u64 = match target_room_id_str.parse() {
                    Ok(id) => id,
                    Err(_) => {
                        send_to_client(sender, "[system] Usage: /join <room_id>\r\n", clients);
                        return;
                    }
                };

                if !rooms.contains_key(&target_room_id) {
                    send_to_client(sender, "[system] Room id not found. Use /rooms to list.\r\n", clients);
                    return;
                }

                let (username, user_id, old_room_id) = if let Some(client) = clients.get_mut(&sender) {
                    let old_room_id = client.room_id;
                    let username = client.username.clone();
                    let user_id = client.id;
                    client.room_id = target_room_id;// Update the client's room by id.
                    (username, user_id, old_room_id)
                } else {
                    return;
                };

                if old_room_id != target_room_id {
                    if let Some(old_room) = rooms.get_mut(&old_room_id) {
                        old_room.members.remove(&sender);// Remove the client token from the old room.
                    }
                    if let Some(new_room) = rooms.get_mut(&target_room_id) {
                        new_room.members.insert(sender);// Add the client token to the new room.
                    }

                    let old_room_name = rooms
                        .get(&old_room_id)
                        .map(|r| r.name.clone())
                        .unwrap_or_else(|| "unknown".to_string());
                    let new_room_name = rooms
                        .get(&target_room_id)
                        .map(|r| r.name.clone())
                        .unwrap_or_else(|| "unknown".to_string());

                    let left_msg = format!("[system] {}#{} left {}:{}\r\n", username, user_id, old_room_id, old_room_name);
                    let joined_msg = format!("[system] {}#{} joined {}:{}\r\n", username, user_id, target_room_id, new_room_name);
                    broadcast_room(old_room_id, &left_msg, clients, rooms);
                    broadcast_room(target_room_id, &joined_msg, clients, rooms);
                } else {
                    send_to_client(sender, "[system] You are already in that room.\r\n", clients);
                }
            } else {
                send_to_client(sender, "[system] Usage: /join <room_id>\r\n", clients);
            }
        }

        "/msg" => {
            let mut fields = cmd.splitn(3, ' ');
            let _ = fields.next();
            let target_user_id = fields.next().map(str::trim).filter(|s| !s.is_empty());
            let body = fields.next().map(str::trim).filter(|s| !s.is_empty());

            if target_user_id.is_none() || body.is_none() {
                send_to_client(sender, "[system] Usage: /msg <user_id> <message>\r\n", clients);
                return;
            }

            let target_user_id: u64 = match target_user_id.unwrap().parse() {
                Ok(id) => id,
                Err(_) => {
                    send_to_client(sender, "[system] Usage: /msg <user_id> <message>\r\n", clients);
                    return;
                }
            };

            let body = body.unwrap();
            let (sender_name, sender_id) = clients
                .get(&sender)
                .map(|c| (c.username.clone(), c.id))
                .unwrap_or_else(|| ("unknown".to_string(), 0));

            let target = clients
                .iter()
                .filter_map(|(token, client)| {
                    if client.id == target_user_id {
                        Some(*token)
                    } else {
                        None
                    }
                })
                .next();

            let Some(target) = target else {
                send_to_client(sender, "[system] User id not found. Use /who to list.\r\n", clients);
                return;
            };

            let incoming = format!("[pm] {}#{}: {}\r\n", sender_name, sender_id, body);
            send_to_client(target, &incoming, clients);

            if target != sender {
                let outgoing = format!("[pm to {}] {}\r\n", target_user_id, body);
                send_to_client(sender, &outgoing, clients);
            }
        }

        "/quit" => {
            if let Some(client) = clients.get(&sender) {
                println!("Client {} requested to quit", client.username);
                if let Some(room) = rooms.get_mut(&client.room_id) {
                    room.members.remove(&sender);
                }
            }
            clients.remove(&sender);// Remove the client from the clients HashMap, effectively disconnecting them.
        }

        _ => {}
    }
}