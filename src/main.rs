mod websocket;

use postcard;
use tokio;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc};

// use blimp_comm;
use crate::websocket::handle_ground_ws_connection;
use blimp_ground_ws_interface::BlimpGroundWebsocketServer;
use blimp_onboard_software::obsw_algo::{BlimpState, MessageB2G, MessageG2B, SensorType};

pub struct GroundChannels {
    pub msg_egress_tx: mpsc::Sender<MessageG2B>,
    // The following are supposed to only be subscribed to by the WS-related code
    pub motors_rx: broadcast::Sender<(u8, f32)>,
    pub servos_rx: broadcast::Sender<(u8, f32)>,
    pub sensors_rx: broadcast::Sender<(SensorType, f64)>,
    pub state_rx: broadcast::Sender<BlimpState>,
}

impl Clone for GroundChannels {
    fn clone(&self) -> Self {
        GroundChannels {
            msg_egress_tx: self.msg_egress_tx.clone(),
            motors_rx: self.motors_rx.clone(),
            servos_rx: self.servos_rx.clone(),
            sensors_rx: self.sensors_rx.clone(),
            state_rx: self.state_rx.clone(),
        }
    }
}

async fn handle_incoming_msg(msg: &MessageB2G, ground_channels: &GroundChannels) {
    match msg {
        MessageB2G::Ping(ping_id) => {
            ground_channels
                .msg_egress_tx
                .send(MessageG2B::Pong(*ping_id))
                .await
                .unwrap();
        }
        MessageB2G::Pong(ping_id) => {
            println!("[handle_incoming_msg] Received pong with id {}", ping_id);
        }
        MessageB2G::ForwardAction(action) => match action {
            blimp_onboard_software::obsw_algo::BlimpAction::SetServo { servo, location } => {
                let _ = ground_channels.servos_rx.send((*servo, *location));
            }
            blimp_onboard_software::obsw_algo::BlimpAction::SetMotor { motor, speed } => {
                let _ = ground_channels.motors_rx.send((*motor, *speed));
            }
            _ => {}
        },
        MessageB2G::ForwardEvent(event) => match event {
            blimp_onboard_software::obsw_algo::BlimpEvent::SensorDataF64(sensor_type, value) => {
                let _ = ground_channels
                    .sensors_rx
                    .send((sensor_type.clone(), *value));
            }
            _ => {}
        },
        MessageB2G::BlimpState(state) => {
            let _ = ground_channels.state_rx.send(state.clone());
        }
    }
}

#[tokio::main]
async fn main() {
    println!("[blimp_ground_d] Hello, world!");

    let comm_client = TcpStream::connect("localhost:9898")
        .await
        .expect("Failed to connect");

    let (mut comm_client_rx, mut comm_client_tx) = comm_client.into_split();

    let (ground_channels, mut msg_egress_rx) = {
        let (msg_egress_tx, msg_egress_rx) = mpsc::channel(128);
        let (motors_rx, _) = broadcast::channel(128);
        let (servos_rx, _) = broadcast::channel(128);
        let (sensors_rx, _) = broadcast::channel(128);
        let (state_rx, _) = broadcast::channel(128);
        (
            GroundChannels {
                msg_egress_tx,
                motors_rx: motors_rx.clone(),
                servos_rx: servos_rx.clone(),
                sensors_rx: sensors_rx.clone(),
                state_rx: state_rx.clone(),
            },
            msg_egress_rx,
        )
    };

    // Communication egress
    tokio::spawn(async move {
        loop {
            let msg = msg_egress_rx.recv().await.unwrap();
            println!("[blimp_ground_d] Sending msg to channel: {:?}", msg);
            let msg_ser = postcard::to_stdvec::<MessageG2B>(&msg).unwrap();
            comm_client_tx
                .write_all(&(msg_ser.len() as u32).to_le_bytes())
                .await
                .unwrap();
            comm_client_tx.write_all(&msg_ser).await.unwrap();
        }
    });

    // Ingress
    {
        let ground_channels = ground_channels.clone();
        tokio::spawn(async move {
            let mut rx_buf = Vec::<u8>::new();
            loop {
                let mut frag_buf: [u8; 256] = [0; 256];
                match comm_client_rx.read(&mut frag_buf).await {
                    Ok(recv_len) => {
                        if recv_len == 0 {
                            println!("[ingress] Communication connection closed!");
                            break;
                        } else {
                            rx_buf.extend_from_slice(&frag_buf[0..recv_len]);
                        }
                    }
                    Err(err) => {
                        println!(
                            "[ingress] Error occurred during reading from communication connection: {}",
                            err
                        );
                        break;
                    }
                }
                while rx_buf.len() >= 4 {
                    let msg_len = u32::from_le_bytes([rx_buf[0], rx_buf[1], rx_buf[2], rx_buf[3]]);
                    if rx_buf.len() as u32 >= 4 + msg_len {
                        let msg = postcard::from_bytes::<MessageB2G>(
                            &rx_buf[4..((4 + msg_len) as usize)],
                        )
                        .expect("Failed to deserialize incoming message");
                        // rx_buf = Vec::from(&rx_buf[((4 + msg_len) as usize)..]);
                        let rx_buf_len = rx_buf.len();
                        rx_buf.copy_within((4 + msg_len as usize)..(rx_buf_len), 0);
                        rx_buf.truncate(rx_buf_len - 4 - msg_len as usize);

                        println!("[blimp_ground_d] Received message: {:?}", msg);
                        handle_incoming_msg(&msg, &ground_channels).await;
                    } else {
                        break;
                    }
                }
            }
        });
    }

    tokio::spawn(async move {
        let mut ws_server = BlimpGroundWebsocketServer::new("127.0.0.1:8765");
        ws_server.bind().await.expect("Failed to bind WS server");
        ws_server
            .run(handle_ground_ws_connection(ground_channels))
            .await
            .expect("Error during running WS server");
    });

    tokio::signal::ctrl_c().await.unwrap();
}
