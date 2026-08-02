use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json;
use tokio::sync::Mutex as TMutex;

use crate::GroundChannels;
use blimp_ground_ws_interface::{
    BlimpGroundWebsocketStreamPair, MessageG2V, MessageV2G, VizInterest,
};
use blimp_onboard_software::obsw_algo::{MessageB2G, MessageG2B, SensorType};

pub fn handle_ground_ws_connection(
    ground_channels: GroundChannels,
) -> impl Fn(
    BlimpGroundWebsocketStreamPair<tokio::net::TcpStream>,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    move |stream_pair: BlimpGroundWebsocketStreamPair<tokio::net::TcpStream>| {
        let ground_channels = ground_channels.clone();
        Box::pin(async move {
            println!("New WebSocket connection!");

            let curr_interest = Arc::new(TMutex::new(VizInterest::new()));
            let stream_pair = Arc::new(stream_pair);

            {
                let curr_interest = curr_interest.clone();
                let stream_pair = stream_pair.clone();
                let mut motors_rx = ground_channels.motors_rx.subscribe();
                let mut servos_rx = ground_channels.servos_rx.subscribe();
                let mut sensors_rx = ground_channels.sensors_rx.subscribe();
                let mut state_rx = ground_channels.state_rx.subscribe();
                tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            motors_update = motors_rx.recv() => {
                                if curr_interest.lock().await.motors {
                                    let motors_update = motors_update.unwrap();
                                    stream_pair.send(
                                        MessageG2V::MotorSpeed {
                                            id: motors_update.0,
                                            speed: motors_update.1})
                                        .await
                                        .unwrap();
                                }
                            }
                            servos_update = servos_rx.recv() => {
                                if curr_interest.lock().await.servos {
                                    let servos_update = servos_update.unwrap();
                                    stream_pair.send(
                                        MessageG2V::ServoPosition {
                                            id: servos_update.0,
                                            angle: servos_update.1})
                                        .await
                                        .unwrap();
                                }
                            }
                            sensors_update = sensors_rx.recv() => {
                                if curr_interest.lock().await.sensors {
                                    let sensors_update = sensors_update.unwrap();
                                    stream_pair.send(
                                        MessageG2V::SensorData {
                                            id: serde_json::to_string::<SensorType>(&sensors_update.0).unwrap(),
                                            data: sensors_update.1})
                                        .await
                                        .unwrap();
                                }
                            }
                            state_update = state_rx.recv() => {
                                if curr_interest.lock().await.state {
                                    let state_update = state_update.unwrap();
                                    stream_pair.send(
                                        MessageG2V::State(state_update))
                                        .await
                                        .unwrap()
                                }
                            }
                        };
                    }
                });
            }

            loop {
                let ws_msg = stream_pair
                    .recv::<MessageV2G>()
                    .await
                    .expect("Couldn't receive message from WS client");

                match ws_msg {
                    MessageV2G::DeclareInterest(interest) => {
                        *(curr_interest.lock().await) = interest;
                    }
                    MessageV2G::Controls(ctrls) => {
                        ground_channels
                            .msg_egress_tx
                            .send(postcard::to_stdvec(&MessageG2B::Control(ctrls)).unwrap())
                            .unwrap();
                    }
                    MessageV2G::CycleCamera => {}
                }
            }
        })
    }
}
