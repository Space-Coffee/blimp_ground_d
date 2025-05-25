use postcard;
use tokio;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// use blimp_comm;
use blimp_onboard_software::obsw_algo::{MessageB2G, MessageG2B};

#[tokio::main]
async fn main() {
    println!("[blimp_ground_d] Hello, world!");

    let comm_client = TcpStream::connect("localhost:9898")
        .await
        .expect("Failed to connect");

    let (mut comm_client_rx, mut comm_client_tx) = comm_client.into_split();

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

    tokio::signal::ctrl_c().await.unwrap();
}
