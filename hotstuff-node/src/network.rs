use std::io::{self, Write};
use ed25519_dalek::SigningKey;
use libp2p::{identity, PeerId};
use std::{net::SocketAddr, time::Duration};

use futures::StreamExt;
use libp2p::{
    multiaddr::Protocol,
    noise, ping, swarm::SwarmEvent, tcp, yamux,
    Multiaddr, SwarmBuilder,
};
use std::collections::HashMap;
use ed25519_dalek::VerifyingKey;
use libp2p::swarm::dial_opts::{DialOpts, PeerCondition};

use hotstuff_block_rs::{
    block_sync::messages::BlockSyncRequest,
    types::data_types::{BlockHeight, ChainID},
    networking::network::Network,
    types::{
        update_sets::ValidatorSetUpdates,
        validator_set::ValidatorSet,
    },
};

use tokio::sync::watch;

use libp2p::{request_response, swarm::NetworkBehaviour, StreamProtocol};

use borsh::{BorshDeserialize, BorshSerialize};
use hotstuff_block_rs::networking::messages::Message;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::sync::mpsc;

// 暂定单条消息最大 16 MiB，后续按区块大小要求调整。
const MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;


pub(crate) enum Outgoing {
    Send {
        peer: VerifyingKey,
        message: Message,
    },
    Broadcast(Message),
}

#[derive(NetworkBehaviour)]
struct NodeBehaviour {
    ping: ping::Behaviour,
    messages: request_response::cbor::Behaviour<Vec<u8>, bool>,

}


#[derive(Clone)]
pub struct NetworkHandle {
    outgoing_tx: mpsc::Sender<Outgoing>,
    incoming_rx: Arc<Mutex<mpsc::Receiver<(VerifyingKey, Message)>>>,
    validator_tx: watch::Sender<ValidatorSet>,
}

impl NetworkHandle {
    pub  fn new(
        outgoing_tx: mpsc::Sender<Outgoing>,
        incoming_rx: mpsc::Receiver<(VerifyingKey, Message)>,
        validator_tx: watch::Sender<ValidatorSet>,
    ) -> Self {
        Self {
            outgoing_tx,
            incoming_rx: Arc::new(Mutex::new(incoming_rx)),
            validator_tx,
        }
    }

    pub(crate) async fn recv_async(&self) -> Option<(VerifyingKey, Message)> {
        self.incoming_rx.lock().await.recv().await
    }
}


impl Network for NetworkHandle {
    fn init_validator_set(&mut self, validator_set: ValidatorSet) {
        self.validator_tx.send_replace(validator_set);
    }

    fn update_validator_set(&mut self, updates: ValidatorSetUpdates) {
        self.validator_tx.send_modify(|validators| {
            validators.apply_updates(&updates);
        });
    }
   

     fn send(&mut self, peer: VerifyingKey, message: Message) {
        if let Err(error) = self.outgoing_tx.try_send(Outgoing::Send { peer, message }) {
            log::warn!("单发消息未能入队：{error}");
        }
    }
     fn broadcast(&mut self, message: Message) {
        if let Err(error) = self.outgoing_tx.try_send(Outgoing::Broadcast(message)) {
            log::warn!("广播消息未能入队：{error}");
        }
    }

     fn recv(&mut self) -> Option<(VerifyingKey, Message)> {
        let mut receiver = self.incoming_rx.try_lock().ok()?;

        receiver.try_recv().ok()
    }
}




pub fn write_frame(
    writer: &mut impl Write,
    payload: &[u8],
) -> io::Result<()> {
    if payload.len() > MAX_FRAME_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "消息超过帧大小限制",
        ));
    }

    let length = payload.len() as u32;

    // 先写长度，再写内容。
    writer.write_all(&length.to_be_bytes())?;
    writer.write_all(payload)?;

    Ok(())
}

pub fn encode_message(message: &Message) -> io::Result<Vec<u8>> {
    let payload = message.try_to_vec()?;

    if payload.len() > MAX_FRAME_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "HotStuff 消息超过大小限制",
        ));
    }

    Ok(payload)
}

pub fn decode_message(payload: &[u8]) -> io::Result<Message> {
    if payload.len() > MAX_FRAME_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "收到的 HotStuff 消息超过大小限制",
        ));
    }

    Message::try_from_slice(payload)
}

pub fn identity_from_signing_key(
    signing_key: &SigningKey,
) -> Result<identity::Keypair, identity::DecodingError> {
    identity::Keypair::ed25519_from_bytes(signing_key.to_bytes())
}

pub fn peer_id_from_public_key(
    public_key: &ed25519_dalek::VerifyingKey,
) -> Result<PeerId, identity::DecodingError> {
    let key = identity::ed25519::PublicKey::try_from_bytes(
        &public_key.to_bytes(),
    )?;

    let key = identity::PublicKey::from(key);

    Ok(key.to_peer_id())
}


fn tcp_multiaddr(socket: SocketAddr) -> Multiaddr {
    let mut address = Multiaddr::empty();

    match socket.ip() {
        std::net::IpAddr::V4(ip) => address.push(Protocol::Ip4(ip)),
        std::net::IpAddr::V6(ip) => address.push(Protocol::Ip6(ip)),
    }

    address.push(Protocol::Tcp(socket.port()));
    address
}

pub(crate) struct NetworkRunner {
    identity: identity::Keypair,
    listen: SocketAddr,
    peer_addresses: HashMap<VerifyingKey, SocketAddr>,
    incoming_tx: mpsc::Sender<(VerifyingKey, Message)>,
    outgoing_rx: mpsc::Receiver<Outgoing>,
    validator_rx: watch::Receiver<ValidatorSet>,
    network_handle: NetworkHandle,
    peer_count_tx: watch::Sender<usize>,
}
pub(crate) fn prepare(
    identity: identity::Keypair,
    listen: SocketAddr,
    peer_addresses: HashMap<VerifyingKey, SocketAddr>,
) -> (NetworkHandle, NetworkRunner) {
    let (incoming_tx, incoming_rx) = mpsc::channel(128);
    let (outgoing_tx, outgoing_rx) = mpsc::channel(128);
    let (validator_tx, validator_rx) = watch::channel(ValidatorSet::new());

    let handle = NetworkHandle::new(outgoing_tx, incoming_rx, validator_tx);

    let (peer_count_tx, _) = watch::channel(0_usize);

    let runner = NetworkRunner {
        identity,
        listen,
        peer_addresses,
        incoming_tx,
        outgoing_rx,
        validator_rx,
        network_handle: handle.clone(),
        peer_count_tx
    };

    (handle, runner)
}

impl NetworkRunner {
    pub(crate) async fn run(self) -> Result<(), Box<dyn std::error::Error>> {
        let Self {
            identity,
            listen,
            peer_addresses,
            incoming_tx,
            mut outgoing_rx,
            mut validator_rx,
            mut network_handle,
            peer_count_tx
        } = self;


        let local_public_key = VerifyingKey::from_bytes(
            &identity.public().try_into_ed25519()?.to_bytes(),
        )?;

        // 把原 run() 的函数体放在这里。
        let mut swarm = SwarmBuilder::with_existing_identity(identity)
        .with_tokio()
        .with_tcp(
            tcp::Config::default().nodelay(true),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_behaviour(|_| NodeBehaviour {
            ping: ping::Behaviour::default(),
            messages: request_response::cbor::Behaviour::new(
                [(
                    StreamProtocol::new("/hotstuff/message-test/1"),
                    request_response::ProtocolSupport::Full,
                )],
                request_response::Config::default(),
            ),
        })?
        .with_swarm_config(|config| {
            config.with_idle_connection_timeout(Duration::from_secs(60))
        })
        .build();


        swarm.listen_on(tcp_multiaddr(listen))?;

        let local_peer_id = *swarm.local_peer_id();
        let mut dial_targets = Vec::new();

     
        let mut peer_keys = HashMap::new();

        for (public_key, socket) in peer_addresses {
            let peer_id = peer_id_from_public_key(&public_key)?;

            if peer_id != local_peer_id {
                dial_targets.push((peer_id, tcp_multiaddr(socket)));
                peer_keys.insert(peer_id, public_key);
            }
        }

        let mut retry = tokio::time::interval(Duration::from_secs(5));
        retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

   

        loop {
            tokio::select! {

                Ok(()) = validator_rx.changed() => {
                    let validators = validator_rx.borrow_and_update();
                
                    for public_key in validators.validators() {
                        let peer_id = peer_id_from_public_key(public_key)?;
                
                        if peer_id != local_peer_id && !peer_keys.contains_key(&peer_id) {
                            log::warn!("验证者 {peer_id} 缺少静态 peer 地址");
                        }
                    }
                }

                Some(command) = outgoing_rx.recv() => {
                    handle_outgoing( &mut swarm,command,&peer_keys,local_public_key,&incoming_tx)?
                }

                _ = retry.tick() => {
                    retry_disconnected(&mut swarm,&dial_targets)
                }
                
                event = swarm.select_next_some() => {
                    let connections_changed = matches!(
                        &event,
                        SwarmEvent::ConnectionEstablished { .. }
                            | SwarmEvent::ConnectionClosed { .. }
                    );

                    handle_swarm_event(
                        &mut swarm,
                        event,
                        &peer_keys,
                        &incoming_tx,
                        &mut network_handle,
                    )?;
                    if connections_changed {
                        peer_count_tx.send_replace(swarm.connected_peers().count());
                    }
                }

                
                result = tokio::signal::ctrl_c() => {
                    result?;
                    log::info!("正在退出网络");
                    return Ok(());
                }
            }
        }
    }


    pub(crate) fn peer_count_receiver(&self) -> watch::Receiver<usize> {
        self.peer_count_tx.subscribe()
    }
}

fn handle_outgoing(
    swarm: &mut libp2p::Swarm<NodeBehaviour>,
    command: Outgoing,
    peer_keys: &HashMap<PeerId, VerifyingKey>,
    local_public_key: VerifyingKey,
    incoming_tx: &mpsc::Sender<(VerifyingKey, Message)>,
) -> Result<(), identity::DecodingError> {
    // 搬入原来的单发和广播逻辑。
    let (targets, message) = match command {
        
        Outgoing::Send { peer, message } => {
            let peer_id = peer_id_from_public_key(&peer)?;


            if peer == local_public_key {
                if let Err(error) = incoming_tx.try_send((local_public_key, message)) {
                    log::warn!("发给本机的消息未能入队：{error}");
                }
                return Ok(());
            }

            if !swarm.is_connected(&peer_id) {
                log::warn!("节点 {peer_id} 尚未连接，本条消息未发送");
                return  Ok(());
            }

            (vec![peer_id], message)
        }
        Outgoing::Broadcast(message) => {

            if let Err(error) = incoming_tx.try_send((local_public_key, message.clone())) {
                log::warn!("广播消息未能投递给本机：{error}");
            }

            let targets: Vec<_> = swarm.connected_peers()
                .filter(|id| peer_keys.contains_key(*id))
                .copied()
                .collect();

            (targets, message)
        }
    };

    if targets.is_empty() {
        return  Ok(());
    }

    match encode_message(&message) {
        Ok(payload) => {
            for peer_id in targets {
                swarm.behaviour_mut().messages.send_request(&peer_id, payload.clone());
            }
        }
        Err(error) => log::warn!("无法编码出站消息：{error}"),
    }
    Ok(())
}


fn retry_disconnected(
    swarm: &mut libp2p::Swarm<NodeBehaviour>,
    dial_targets: &[(PeerId, Multiaddr)],
) {
    for (peer_id, address) in dial_targets {
        if swarm.is_connected(peer_id) {
            continue;
        }

        let dial = DialOpts::peer_id(*peer_id)
            .condition(PeerCondition::DisconnectedAndNotDialing)
            .addresses(vec![address.clone()])
            .allocate_new_port()
            .build();

        match swarm.dial(dial) {
            Ok(()) => log::info!("开始连接 {peer_id}，地址 {address}"),
            Err(libp2p::swarm::DialError::DialPeerConditionFalse(_)) => {}
            Err(error) => log::warn!("无法发起连接 {peer_id}：{error}"),
        }
    }
}


fn handle_swarm_event(
    swarm: &mut libp2p::Swarm<NodeBehaviour>,
    event: SwarmEvent<NodeBehaviourEvent>,
    peer_keys: &HashMap<PeerId, VerifyingKey>,
    incoming_tx: &mpsc::Sender<(VerifyingKey, Message)>,
    network_handle: &mut NetworkHandle,
) -> Result<(), Box<dyn std::error::Error>> {
    // 把原来 `event = swarm.select_next_some()` 里面
    // 的整个 `match event { ... }` 搬到这里。
        match event {
            SwarmEvent::NewListenAddr { address, .. } => {
                log::info!("libp2p 正在监听：{address}");
            }
            SwarmEvent::ConnectionEstablished { peer_id,num_established, .. } => {
                log::info!("节点已连接：{peer_id}");
            }
            SwarmEvent::ConnectionClosed { peer_id, cause, .. } => {
                log::info!("连接关闭：{peer_id}，原因：{cause:?}");
            }
            SwarmEvent::Behaviour(NodeBehaviourEvent::Ping(event)) => {
                log::info!("Ping 事件：{event:?}");
            }
            SwarmEvent::Behaviour(NodeBehaviourEvent::Messages(event)) => {
                match event {
                    request_response::Event::Message { peer, message, .. } => {
                        match message {
                            request_response::Message::Request { request, channel, .. } => {
                                let accepted = match peer_keys.get(&peer) {
                                    Some(public_key) => match decode_message(&request) {
                                        Ok(message) => {
                                            match incoming_tx.try_send((*public_key, message)) {
                                                Ok(()) => true,
                                                Err(error) => {
                                                    log::warn!("无法将 {peer} 的消息放入接收队列：{error}");
                                                    false
                                                }
                                            }
                                        }
                                        Err(error) => {
                                            log::warn!("解码 {peer} 的消息失败：{error}");
                                            false
                                        }
                                    },
                                    None => {
                                        log::warn!("忽略未配置 peer {peer} 发来的消息");
                                        false
                                    }
                                };
            
                                if swarm.behaviour_mut().messages
                                    .send_response(channel, accepted)
                                    .is_err()
                                {
                                    log::warn!("无法向 {peer} 返回确认");
                                }
                            }
                            request_response::Message::Response { response, .. } => {
                                if !response {
                                    log::warn!("{peer} 未接受消息");
                                }
                            }
                        }
                    }
                    request_response::Event::ResponseSent { .. } => {}
                    other => log::warn!("消息协议事件：{other:?}"),
                }
            }
            SwarmEvent::ListenerError { error, .. } => {
                return Err(error.into());
            }
            SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
                log::warn!("连接失败 {peer_id:?}：{error}");
            }
            _ => {}
        }
    

    Ok(())
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_length_then_payload() {
        let mut output = Vec::new();

        write_frame(&mut output, b"hello").unwrap();

        assert_eq!(
            output,
            vec![0, 0, 0, 5, b'h', b'e', b'l', b'l', b'o']
        );
    }

    #[test]
    fn network_send_enqueues_message_for_the_right_peer() {
        let (outgoing_tx, mut outgoing_rx) = mpsc::channel(4);
        let (_incoming_tx, incoming_rx) = mpsc::channel(4);
        let (validator_tx, _validator_rx) = watch::channel(ValidatorSet::new());

        let mut handle = NetworkHandle::new(outgoing_tx, incoming_rx, validator_tx);

        let peer = SigningKey::from_bytes(&[1; 32]).verifying_key();
        let message = Message::from(BlockSyncRequest {
            chain_id: ChainID::new(1),
            start_height: BlockHeight::new(42),
            limit: 1,
        });
        let expected_payload = encode_message(&message).unwrap();

        // 明确从 HotStuff 的 Network 接口调用。
        Network::send(&mut handle, peer, message);

        let command = outgoing_rx.try_recv().expect("发送队列里应该有一条指令");

        let Outgoing::Send {
            peer: actual_peer,
            message: actual_message,
        } = command else {
            panic!("预期单发指令");
        };

        assert_eq!(actual_peer, peer);
        assert_eq!(encode_message(&actual_message).unwrap(), expected_payload);
    }
}