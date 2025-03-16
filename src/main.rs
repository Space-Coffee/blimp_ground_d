use tokio;

use blimp_comm;

#[tokio::main]
async fn main() {
    println!("[blimp_ground_d] Hello, world!");
    let channels = vec![blimp_comm::CommChannel::Client(core::net::SocketAddr::new(
        std::net::IpAddr::V4(core::net::Ipv4Addr::new(127, 0, 0, 1)),
        9898,
    ))];
    let (comm_state, managed_egress_chan, mut managed_ingress_chan) =
        blimp_comm::start_communication(channels).await;

    //let egress_chan = comm_state.read().await.channels_instances[0]
    //    .lock()
    //    .await
    //    .egress_chan
    //    .clone();
    comm_state.write().await.current_channel = Some(0); //For debug

    tokio::spawn(async move {
        loop {
            println!("[blimp_ground_d] Sending msg to channel...");
            if let Ok(recv_count) = managed_egress_chan.send(blimp_comm::ChannelMsg::Heartbeat) {
                println!("[blimp_ground_d] Send to {} receivers", recv_count);
            }

            tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        }
    });

    tokio::spawn(async move {
        loop {
            if let Ok(msg) = managed_ingress_chan.recv().await {
                println!("[blimp_ground_d] Received message: {:?}", msg);
            }
        }
    });

    tokio::signal::ctrl_c().await.unwrap();
}
