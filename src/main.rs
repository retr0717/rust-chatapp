    use mio::{Events, Interest, Poll, Token};
    use mio::net::{TcpListener, TcpStream};

    use std::collections::{HashMap, HashSet};
    use std::io::{Read, Write};

    const SERVER: Token = Token(0);// Token for the server socket, clients will start from Token(1) and increment for each new client.

    struct Client{
        socket : TcpStream,
        buffer: Vec<u8>,
        username: String,
        room: String,
    }

    fn main() -> std::io::Result<()> {
        let mut poll = Poll::new()?;// Create a new Poll instance to monitor events.
        let mut events = Events::with_capacity(128);// Create an Events instance to store the events that are ready.

        let addr = "127.0.0.1:8080".parse().unwrap();// Define the address and port for the server to listen on.
        let mut server = TcpListener::bind(addr)?;// Create a new TCP listener bound to the specified address.

        poll.registry().register(&mut server, SERVER, Interest::READABLE)?;// Register the server socket with the poll instance to monitor for readability (incoming connections).

        let mut unique_token = 1;// Initialize a unique token counter for clients, starting from 1 since 0 is reserved for the server.
        let mut clients: HashMap<Token, Client> = HashMap::new();// Create a HashMap to store client connections, mapping from Token to Client.
        let mut rooms: HashMap<String, HashSet<Token>> = HashMap::new();// Create a HashMap to manage chat rooms, mapping from room name to a set of client tokens.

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

                                    stream.set_nodelay(true)?;// Send small chat messages immediately.

                                    poll.registry().register(
                                        &mut stream,
                                        token,
                                        Interest::READABLE,
                                    )?;// Register the new client stream with the poll instance to monitor for readability (incoming messages).

                                    clients.insert(token, Client { socket: stream, buffer: Vec::new(), username: "anonymous".into(), room: "lobby".into() });// Add the new client stream to the clients HashMap, associating it with its token.
                                    rooms.entry("lobby".to_string()).or_insert_with(HashSet::new).insert(token);// Add the client token to the "lobby" room in the rooms HashMap.
                                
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
                            handle_message(token, message, &mut clients, &mut rooms);// Handle the message from the client, which may involve broadcasting it to other clients in the same room.
                        }

                         if disconnected {// If the client has disconnected, we remove it from the clients HashMap and print a message.
                            if let Some(client) = clients.remove(&token) {
                                println!("Client disconnected: {}", client.socket.peer_addr().unwrap());
                                if let Some(room_clients) = rooms.get_mut(&client.room) {
                                    room_clients.remove(&token);// Remove the client token from the room it was in.
                                }
                                println!("Client {} disconnected", client.username);
                            }
                        }
                    }
            }
        }
    }
}

fn broadcast_room(room: &str, text: &str, clients: &mut HashMap<Token, Client>, rooms: &HashMap<String, HashSet<Token>>) {
    let recipients: Vec<Token> = rooms
        .get(room)
        .map(|users| users.iter().copied().collect())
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

fn handle_message(sender: Token, msg: String, clients: &mut HashMap<Token, Client>, rooms: &mut HashMap<String, HashSet<Token>>) {
    if msg.starts_with("/") {
        handle_command(sender, &msg, clients, rooms);
        return;
    }

    let (username, room) = {// Get the username and room of the sender client.
        let c = &clients[&sender];
        (c.username.clone(), c.room.clone())
    };

    let full_msg = format!("{}: {}\r\n", username, msg); // Format the message to include the sender's username.
    broadcast_room(&room, &full_msg, clients, rooms);
}

fn handle_command(sender: Token, cmd: &str, clients: &mut HashMap<Token, Client>, rooms: &mut HashMap<String, HashSet<Token>>) {

    let parts: Vec<&str> = cmd.split_whitespace().collect();// Split the command into parts based on whitespace.

    match parts[0] {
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
            if let Some(new_room) = parts.get(1){
                let new_room = new_room.to_string();

                let (username, old_room) = if let Some(client) = clients.get_mut(&sender) {
                    let old_room = client.room.clone();
                    let username = client.username.clone();
                    client.room = new_room.clone();// Update the client's room.
                    (username, old_room)
                } else {
                    return;
                };

                if old_room != new_room {
                    if let Some(old_room_clients) = rooms.get_mut(&old_room) {
                        old_room_clients.remove(&sender);// Remove the client token from the old room in the rooms HashMap.
                    }
                    rooms.entry(new_room.clone()).or_insert_with(HashSet::new).insert(sender);// Add the client token to the new room in the rooms HashMap.

                    let left_msg = format!("[system] {} left {}\r\n", username, old_room);
                    let joined_msg = format!("[system] {} joined {}\r\n", username, new_room);
                    broadcast_room(&old_room, &left_msg, clients, rooms);
                    broadcast_room(&new_room, &joined_msg, clients, rooms);
                } else {
                    send_to_client(sender, "[system] You are already in that room.\r\n", clients);
                }
            } else {
                send_to_client(sender, "[system] Usage: /join <room_name>\r\n", clients);
            }
        }

        "/quit" => {
            if let Some(client) = clients.get_mut(&sender) {
                println!("Client {} requested to quit", client.username);
            }
            clients.remove(&sender);// Remove the client from the clients HashMap, effectively disconnecting them.
        }

        _ => {}
    }
}