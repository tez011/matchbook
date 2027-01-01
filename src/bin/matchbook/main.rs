use std::io::{Read, Write};
use std::net::SocketAddr;
use std::num::NonZeroU64;

use mio::net::{TcpListener, TcpStream, UdpSocket};
use mio::{Events, Interest, Poll, Token};
use slab::Slab;

const MAX_SOCKETS: usize = 1 << (usize::BITS - 1);
const TCP_LISTENER: Token = Token(MAX_SOCKETS + 0);
const UDP_LISTENER: Token = Token(MAX_SOCKETS + 1);
const COMMAND_BURST_LIMIT: usize = 500;

#[derive(Debug)]
struct NetBuffer {
    buf: Box<[u8]>,
    rp: usize,
    wp: usize,
}
impl NetBuffer {
    fn new(capacity: usize) -> Self {
        Self {
            buf: vec![0u8; capacity].into_boxed_slice(),
            rp: 0,
            wp: 0,
        }
    }
    fn empty(&self) -> bool {
        self.rp == self.wp
    }
    fn read_buffer(&self) -> &[u8] {
        &self.buf[self.rp..self.wp]
    }
    fn write_buffer(&mut self) -> &mut [u8] {
        if self.wp == self.buf.len() && self.rp > 0 {
            self.buf.copy_within(self.rp..self.wp, 0);
            self.wp -= self.rp;
            self.rp = 0;
        }
        &mut self.buf[self.wp..]
    }
    fn advance_reader(&mut self, i: usize) {
        self.rp += i;
        if self.rp == self.wp {
            self.rp = 0;
            self.wp = 0;
        }
    }
    fn advance_writer(&mut self, i: usize) {
        self.wp += i;
        assert!(self.wp <= self.buf.len());
    }
}
impl std::io::Write for NetBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let write_buffer = self.write_buffer();
        let len = write_buffer.len().min(buf.len());
        if len > 0 {
            write_buffer[..len].copy_from_slice(&buf[..len]);
            self.advance_writer(len);
        }
        Ok(len)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
struct Client {
    stream: TcpStream,
    tcp_addr: SocketAddr,
    udp_addr: Option<SocketAddr>,
    identity: Option<NonZeroU64>,
    rbuf: NetBuffer,
    tcp_wbuf: NetBuffer,
    wants_write: bool,
}
impl Client {
    fn new(stream: TcpStream, addr: SocketAddr) -> Self {
        Self {
            stream,
            tcp_addr: addr,
            udp_addr: None,
            identity: None,
            rbuf: NetBuffer::new(16384),
            tcp_wbuf: NetBuffer::new(65536),
            wants_write: false,
        }
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum StreamInput {
    Hello { identity: NonZeroU64 },
    CancelAll,
}

#[derive(Debug, serde::Deserialize)]
struct UdpHello {
    session: usize,
    identity: u64,
}

#[derive(Debug, serde::Serialize)]
struct HelloBack {
    session: usize,
}

#[derive(Debug)]
struct Server {
    poll: Poll,
    clients: Slab<Client>,
    tcp_socket: TcpListener,
    udp_socket: UdpSocket,
    udp_buffer: Box<[u8]>,
    pending_clients: std::collections::VecDeque<usize>,
    drop_clients: std::collections::BTreeSet<usize>,
}
impl Server {
    fn new(listen_address: SocketAddr) -> std::io::Result<Self> {
        let poll = Poll::new()?;
        let mut tcp_socket = TcpListener::bind(listen_address)?;
        let mut udp_socket = UdpSocket::bind(listen_address)?;

        poll.registry()
            .register(&mut tcp_socket, TCP_LISTENER, Interest::READABLE)?;
        poll.registry()
            .register(&mut udp_socket, UDP_LISTENER, Interest::READABLE)?;
        Ok(Self {
            poll,
            clients: Slab::<Client>::with_capacity(4096),
            tcp_socket,
            udp_socket,
            udp_buffer: vec![0; 65536].into_boxed_slice(),
            pending_clients: Default::default(),
            drop_clients: Default::default(),
        })
    }

    fn run(mut self) -> std::io::Result<()> {
        let mut events = Events::with_capacity(4096);
        let mut scratch_commands = Vec::with_capacity(16);
        let mut buf = [0u8; 256];

        loop {
            self.poll
                .poll(&mut events, Some(std::time::Duration::ZERO))?;
            for event in events.iter() {
                match event.token() {
                    TCP_LISTENER => loop {
                        match self.tcp_socket.accept() {
                            Ok((mut stream, peer_address)) => {
                                stream.set_nodelay(true)?;
                                let entry = self.clients.vacant_entry();
                                let token = Token(entry.key());
                                self.poll.registry().register(
                                    &mut stream,
                                    token,
                                    Interest::READABLE,
                                )?;
                                entry.insert(Client::new(stream, peer_address));
                            }
                            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                            Err(e) => return Err(e),
                        }
                    },
                    UDP_LISTENER => loop {
                        match self.udp_socket.recv_from(&mut buf) {
                            Ok((len, peer_address)) => {
                                self.handle_udp_hello(&buf[0..len], peer_address);
                            }
                            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                            Err(e) => return Err(e),
                        }
                    },
                    Token(i) => {
                        if self.drop_clients.contains(&i) {
                            continue;
                        }
                        if self.handle_client(i, event, &mut scratch_commands).is_err() {
                            scratch_commands.clear();
                            self.drop_clients.insert(i);
                        }
                    }
                }
            }
            while let Some(i) = self.drop_clients.pop_first() {
                let _ = self.process_command(i, StreamInput::CancelAll);
                self.deregister_client(i)?;
            }
            if let Some(i) = self.pending_clients.pop_front() {
                if self.handle_read(i, &mut scratch_commands).is_err() {
                    scratch_commands.clear();
                    self.drop_clients.insert(i);
                }
            }
        }
    }

    fn write_tcp<T>(&mut self, client_id: usize, value: &T)
    where
        T: ?Sized + serde::Serialize,
    {
        match serde_json::to_writer(&mut self.clients[client_id].tcp_wbuf, value) {
            Ok(()) => {
                if self.clients[client_id].wants_write == false {
                    self.clients[client_id].wants_write = true;
                    self.poll
                        .registry()
                        .reregister(
                            &mut self.clients[client_id].stream,
                            Token(client_id),
                            Interest::READABLE | Interest::WRITABLE,
                        )
                        .unwrap();
                }
            }
            Err(e) if e.is_data() || e.is_syntax() => Err(e).unwrap(),
            Err(_) => {
                self.drop_clients.insert(client_id);
            }
        }
    }

    fn write_udp<T>(&mut self, client_id: usize, value: &T)
    where
        T: ?Sized + serde::Serialize,
    {
        if let Some(udp_addr) = self.clients[client_id].udp_addr {
            let mut cursor = std::io::Cursor::new(&mut *self.udp_buffer);
            match serde_json::to_writer(&mut cursor, value) {
                Ok(()) => {
                    let len = cursor.position() as usize;
                    let _ = self.udp_socket.send_to(&self.udp_buffer[..len], udp_addr);
                }
                Err(e) if e.is_data() || e.is_syntax() => Err(e).unwrap(),
                Err(_) => (),
            }
        }
    }

    fn deregister_client(&mut self, client_id: usize) -> std::io::Result<()> {
        if let Some(client) = self.clients.get_mut(client_id) {
            self.poll.registry().deregister(&mut client.stream)?;
            self.pending_clients.retain(|&i| i != client_id);
            self.clients.remove(client_id);
        }
        Ok(())
    }

    fn handle_read(
        &mut self,
        client_id: usize,
        commands: &mut Vec<StreamInput>,
    ) -> std::io::Result<()> {
        let mut executed_commands = 0usize;
        loop {
            if let Some(client) = self.clients.get_mut(client_id) {
                let spare = client.rbuf.write_buffer();
                if spare.is_empty() {
                    return Err(std::io::Error::from(std::io::ErrorKind::StorageFull));
                }
                match client.stream.read(spare) {
                    Ok(0) => {
                        return Err(std::io::Error::from(std::io::ErrorKind::ConnectionAborted));
                    }
                    Ok(n) => {
                        client.rbuf.wp += n;

                        let mut des =
                            serde_json::Deserializer::from_slice(client.rbuf.read_buffer())
                                .into_iter::<StreamInput>();
                        while let Some(item) = des.next() {
                            match item {
                                Ok(c) => commands.push(c),
                                Err(e) if e.is_eof() => break,
                                Err(_) => {
                                    return Err(std::io::Error::from(
                                        std::io::ErrorKind::InvalidData,
                                    ));
                                }
                            }
                        }
                        client.rbuf.advance_reader(des.byte_offset());
                    }
                    Err(e) => match e.kind() {
                        std::io::ErrorKind::WouldBlock => break,
                        std::io::ErrorKind::Interrupted => continue,
                        _ => return Err(e),
                    },
                }
            } else {
                return Err(std::io::Error::from(std::io::ErrorKind::NotFound));
            }

            executed_commands += commands.len();
            commands
                .drain(..)
                .for_each(|command| self.process_command(client_id, command));
            if executed_commands >= COMMAND_BURST_LIMIT {
                self.pending_clients.push_back(client_id);
                break;
            }
        }
        Ok(())
    }

    fn handle_write(&mut self, client_id: usize) -> std::io::Result<()> {
        let Some(client) = self.clients.get_mut(client_id) else {
            return Err(std::io::Error::from(std::io::ErrorKind::NotFound));
        };

        debug_assert!(client.wants_write);
        while client.tcp_wbuf.empty() == false {
            match client.stream.write(client.tcp_wbuf.read_buffer()) {
                Ok(0) => return Err(std::io::Error::from(std::io::ErrorKind::ConnectionAborted)),
                Ok(n) => client.tcp_wbuf.advance_reader(n),
                Err(e) => match e.kind() {
                    std::io::ErrorKind::Interrupted => continue,
                    std::io::ErrorKind::WouldBlock => return Ok(()),
                    _ => return Err(e),
                },
            }
        }

        client.wants_write = false;
        self.poll
            .registry()
            .reregister(&mut client.stream, Token(client_id), Interest::READABLE)
            .unwrap();
        Ok(())
    }

    fn handle_client(
        &mut self,
        client_id: usize,
        event: &mio::event::Event,
        commands: &mut Vec<StreamInput>,
    ) -> std::io::Result<()> {
        if event.is_readable() {
            self.handle_read(client_id, commands)?;
        }
        if event.is_writable() {
            self.handle_write(client_id)?;
        }
        Ok(())
    }

    fn handle_udp_hello(&mut self, message: &[u8], peer_address: SocketAddr) {
        if let Ok(hello) = serde_json::from_slice::<UdpHello>(message) {
            if let Some(client) = self.clients.get_mut(hello.session) {
                if client.identity.is_some_and(|i| i.get() == hello.identity)
                    && client.tcp_addr.ip() == peer_address.ip()
                {
                    client.udp_addr = Some(peer_address);
                    self.write_udp(
                        hello.session,
                        &HelloBack {
                            session: hello.session,
                        },
                    );
                }
            }
        }
    }

    fn process_command(&mut self, client_id: usize, command: StreamInput) {
        if self.clients[client_id].identity.is_none() {
            if let StreamInput::Hello { identity } = command {
                self.clients[client_id].identity = Some(identity);
                self.write_tcp(client_id, &HelloBack { session: client_id });
            }
        }
    }
}

fn main() {
    let args = std::env::args().collect::<Vec<_>>();
    let mut port = 44444;
    if args.len() > 1 {
        if let Ok(p) = args[1].parse() {
            port = p;
        }
    }

    let listen_address = SocketAddr::new("127.0.0.1".parse().unwrap(), port);
    let server = Server::new(listen_address).unwrap();
    server.run().unwrap();
}
