use tokio;

use blimp_comm;

#[tokio::main]
async fn main() {
    println!("Hello, world!");
    let channels = vec![blimp_comm::CommChannel::Client(core::net::SocketAddr::new(
        std::net::IpAddr::V4(core::net::Ipv4Addr::new(127, 0, 0, 1)),
        9898,
    ))];
    let chans_instances = blimp_comm::start_communication(channels).await;

    let tx_chan = chans_instances.read().await[0].lock().await.tx_chan.clone();
    tokio::spawn(async move {
        loop {
            println!("Sending msg to channel...");
            if let Ok(recv_count) = tx_chan.send(blimp_comm::ChannelMsg::Heartbeat) {
                println!("Send to {} receivers", recv_count);
            }

            tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        }
    });

    tokio::signal::ctrl_c().await.unwrap();
}
