mod config_file;
mod websocket;

use postcard;
use tokio;
use tokio::sync::broadcast;

use crate::websocket::handle_ground_ws_connection;
use blimp_comm_mk2;
use blimp_ground_ws_interface::BlimpGroundWebsocketServer;
use blimp_onboard_software::obsw_algo::{BlimpState, MessageB2G, MessageG2B, SensorType};

pub struct GroundChannels {
    pub msg_egress_tx: broadcast::Sender<Vec<u8>>,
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
                .send(postcard::to_stdvec(&MessageG2B::Pong(*ping_id)).unwrap())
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

    let config = config_file::read_config()
        .await
        .expect("Couldn't read config!");

    let (conn_man_tx, conn_man_rx) = tokio::sync::oneshot::channel();
    let rt = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let local = tokio::task::LocalSet::new();
        rt.block_on(
            local.run_until(blimp_comm_mk2::GroundConnectionManager::new(
                config
                    .remote_endpoints
                    .iter()
                    .map(|endpoint| {
                        std::net::SocketAddr::from((
                            <std::net::IpAddr as std::str::FromStr>::from_str(&endpoint.addr)
                                .expect("Incorrect IP address"),
                            endpoint.port,
                        ))
                    })
                    .collect(),
                conn_man_tx,
            )),
        );
    });
    let conn_man = conn_man_rx
        .await
        .expect("Failed to receive newly created ground connection manager");
    let (egress_tx, mut ingress_rx) = conn_man.get_channels().await;

    let ground_channels = {
        let (motors_rx, _) = broadcast::channel(128);
        let (servos_rx, _) = broadcast::channel(128);
        let (sensors_rx, _) = broadcast::channel(128);
        let (state_rx, _) = broadcast::channel(128);
        GroundChannels {
            msg_egress_tx: egress_tx,
            motors_rx: motors_rx.clone(),
            servos_rx: servos_rx.clone(),
            sensors_rx: sensors_rx.clone(),
            state_rx: state_rx.clone(),
        }
    };

    // Ingress
    {
        let ground_channels = ground_channels.clone();
        tokio::spawn(async move {
            loop {
                if let Some(msg) = ingress_rx.recv().await {
                    let msg_deserialized = postcard::from_bytes(&msg)
                        .expect("[blimp_ground_d] Failed to deserialize incoming message!");
                    println!("[blimp_ground_d] Received message: {:?}", msg_deserialized);
                    handle_incoming_msg(&msg_deserialized, &ground_channels).await;
                } else {
                    eprintln!("Ingress channel closed!");
                    break;
                }
            }
        });
    }

    tokio::spawn(async move {
        let mut ws_server = BlimpGroundWebsocketServer::new(&config.ws_server_address);
        ws_server.bind().await.expect("Failed to bind WS server");
        ws_server
            .run(handle_ground_ws_connection(ground_channels))
            .await
            .expect("Error during running WS server");
    });

    tokio::signal::ctrl_c().await.unwrap();
}
