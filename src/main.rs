use mio::{Events, Interest, Poll, Token};
use mio::net::{TcpListener};

fn main() -> std::io::Result<()> {
    let mut poll = Poll::new()?;// Create a poll instance for monitoring events.
    let mut events = Events::with_capacity(128);// Create an events container to store the events that are ready.

    let addr = "127.0.0.1:8080".parse().unwrap();// Define the address and port to listen on.
    let mut server = TcpListener::bind(addr)?;// Create a TCP listener that binds to the specified address.

    const SERVER: Token = Token(0);// Define a token for the server socket to identify it in the event loop.

    poll.registry().register(&mut server, SERVER, Interest::READABLE)?;// Register the server socket with the poll instance to monitor it for readability (i.e., incoming connections).

    loop {
        poll.poll(&mut events, None)?;// Wait for events to occur and populate the events container.

        for event in events.iter() {
            match event.token() {
                SERVER => {
                    let (mut connection, address) = server.accept()?;
                    println!("New connection from {}", address);
                    // Here you would typically register the new connection with the poll instance
                }
                _ => {
                    // Handle other tokens (e.g., client connections)
                }
            }
        }
    }
}