mod websocket;

use postcard;
use tokio;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc};

// use blimp_comm;
use crate::websocket::handle_ground_ws_connection;
use blimp_ground_ws_interface::BlimpGroundWebsocketServer;
use blimp_onboard_software::obsw_algo::{MessageB2G, MessageG2B, SensorType};

pub struct GroundChannels {
    pub msg_egress_tx: mpsc::Sender<MessageG2B>,
    // The following are supposed to only be subscribed to by the WS-related code
    pub motors_rx: broadcast::Sender<(u8, i32)>,
    pub servos_rx: broadcast::Sender<(u8, i16)>,
    pub sensors_rx: broadcast::Sender<(SensorType, f64)>,
}

impl Clone for GroundChannels {
    fn clone(&self) -> Self {
        GroundChannels {
            msg_egress_tx: self.msg_egress_tx.clone(),
            motors_rx: self.motors_rx.clone(),
            servos_rx: self.servos_rx.clone(),
            sensors_rx: self.sensors_rx.clone(),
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

    let ground_channels = GroundChannels {
        msg_egress_tx: mpsc::channel(128).0,
        motors_rx: broadcast::channel(128).0,
        servos_rx: broadcast::channel(128).0,
        sensors_rx: broadcast::channel(128).0,
    };

    tokio::spawn(async move {
        loop {
            println!("[blimp_ground_d] Sending msg to channel...");
            let msg_ser = postcard::to_stdvec::<MessageG2B>(&MessageG2B::Ping(0)).unwrap();
            comm_client_tx
                .write_all(&(msg_ser.len() as u32).to_le_bytes())
                .await
                .unwrap();
            comm_client_tx.write_all(&msg_ser).await.unwrap();

            tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        }
    });

    tokio::spawn(async move {
        let mut rx_buf = Vec::<u8>::new();
        loop {
            let mut frag_buf: [u8; 256] = [0; 256];
            if let Ok(recv_len) = comm_client_rx.read(&mut frag_buf).await {
                rx_buf.extend_from_slice(&frag_buf[0..recv_len])
            }
            if rx_buf.len() >= 4 {
                let msg_len = u32::from_le_bytes([rx_buf[0], rx_buf[1], rx_buf[2], rx_buf[3]]);
                if rx_buf.len() as u32 >= 4 + msg_len {
                    let msg =
                        postcard::from_bytes::<MessageB2G>(&rx_buf[4..((4 + msg_len) as usize)])
                            .expect("Failed to deserialize incoming message");

                    println!("[blimp_ground_d] Received message: {:?}", msg);
                }
            }
        }
    });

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
