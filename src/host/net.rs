//! The engine's wire: an iroh endpoint of its own, on ALPN `agent-knowledge/sync/1`.
//!
//! Peers find each other through the mesh state (each member publishes its device id and
//! endpoint address in its own slice). The device with the lower id dials. On a new connection
//! each side sends its device id first (the prelude), then engine frames flow both ways. The
//! accepting side admits only an endpoint the mesh state lists under that device id, so the mesh
//! stays the trust boundary.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use agent_sync::model::DeviceId;
use agent_sync::protocol::{Decoder, Message};
use anyhow::{Context, Result, anyhow, bail};
use habilis_network::iroh::endpoint::{Connection, Incoming, RecvStream, SendStream};
use habilis_network::iroh::{Endpoint, EndpointAddr, EndpointId};
use habilis_network::net::{TransportHandles, build_endpoint, endpoint_addr_from_json, endpoint_addr_to_json};
use habilis_network::protocol::LookupOpts;
use serde_json::Value;
use tokio::sync::mpsc;

pub const ALPN: &[u8] = b"agent-knowledge/sync/1";
const PRELUDE_MAX: usize = 256;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn bind(lookups: &LookupOpts) -> Result<Endpoint> {
    build_endpoint(lookups, None, None, vec![ALPN.to_vec()], TransportHandles::default())
        .await
        .map_err(|error| anyhow!("{error}"))
}

/// This endpoint's address, as the JSON other members dial.
pub fn address_json(endpoint: &Endpoint) -> Value {
    endpoint_addr_to_json(&endpoint.addr())
}

pub fn address_from_json(json: &Value) -> Option<(EndpointId, EndpointAddr)> {
    endpoint_addr_from_json(json).ok()
}

/// An open connection to a peer, after the prelude.
pub struct Link {
    pub connection: Connection,
    pub send: SendStream,
    pub recv: RecvStream,
}

/// Dial `address`, expecting `peer` on the other end.
pub async fn dial(endpoint: &Endpoint, address: EndpointAddr, me: &DeviceId, peer: &DeviceId) -> Result<Link> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let connection = endpoint.connect(address, ALPN).await?;
        let (mut send, mut recv) = connection.open_bi().await?;
        write_prelude(&mut send, me).await?;
        let answered = read_prelude(&mut recv).await?;
        if &answered != peer {
            connection.close(1u32.into(), b"wrong device");
            bail!("dialed {peer} but {answered} answered");
        }
        Ok(Link { connection, send, recv })
    })
    .await
    .context("handshake timed out")?
}

/// Accept a connection. `admit` says which device the mesh lists for an endpoint id; the dialer
/// must claim that device in its prelude. An endpoint the mesh state does not list yet is
/// refused; the dialer retries on its next tick, by when the state has caught up.
pub async fn accept(
    incoming: Incoming,
    me: &DeviceId,
    admit: impl Fn(EndpointId) -> Option<DeviceId>,
) -> Result<(DeviceId, Link)> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let connection = incoming.await?;
        let (mut send, mut recv) = connection.accept_bi().await?;
        let claimed = read_prelude(&mut recv).await?;
        // The lower id dials. A dial from the other side is a bug or a second link to race the
        // first: refuse it.
        if claimed >= *me {
            connection.close(4u32.into(), b"the lower id dials");
            bail!("{claimed} dialed {me}, but the lower id dials");
        }
        let listed = admit(connection.remote_id());
        if listed.as_ref() != Some(&claimed) {
            connection.close(2u32.into(), b"not a member");
            bail!("refused {claimed}: the mesh lists {listed:?} for that endpoint");
        }
        write_prelude(&mut send, me).await?;
        Ok((claimed, Link { connection, send, recv }))
    })
    .await
    .context("handshake timed out")?
}

async fn write_prelude(send: &mut SendStream, me: &DeviceId) -> Result<()> {
    let bytes = me.as_str().as_bytes();
    send.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    send.write_all(bytes).await?;
    Ok(())
}

async fn read_prelude(recv: &mut RecvStream) -> Result<DeviceId> {
    let mut len = [0u8; 4];
    recv.read_exact(&mut len).await?;
    let len = u32::from_be_bytes(len) as usize;
    if len > PRELUDE_MAX {
        bail!("prelude of {len} bytes");
    }
    let mut bytes = vec![0u8; len];
    recv.read_exact(&mut bytes).await?;
    DeviceId::new(String::from_utf8(bytes)?).context("invalid device id in prelude")
}

/// Run a link: frames from `outgoing` are written, and each one's charge is released from
/// `queued` once on the wire. Frames read are decoded and sent to `incoming` through `wrap`; a
/// full `incoming` makes the reader wait, which pushes back on the peer. Returns when either side
/// ends or the connection is closed; dropping the sender of `outgoing` also ends it.
pub async fn drive<T>(
    link: Link,
    mut outgoing: mpsc::UnboundedReceiver<(Vec<u8>, usize)>,
    queued: Arc<AtomicUsize>,
    incoming: mpsc::Sender<T>,
    wrap: impl Fn(Message) -> T,
) -> Result<()> {
    let Link {
        connection,
        mut send,
        mut recv,
    } = link;
    let writer = async {
        while let Some((frame, charge)) = outgoing.recv().await {
            send.write_all(&frame).await?;
            queued.fetch_sub(charge, Ordering::Relaxed);
        }
        let _ = send.finish();
        anyhow::Ok(())
    };
    let reader = async {
        let mut decoder = Decoder::new();
        let mut buffer = vec![0u8; 64 * 1024];
        loop {
            let Some(read) = recv.read(&mut buffer).await? else {
                return anyhow::Ok(());
            };
            decoder.push(&buffer[..read]);
            while let Some(message) = decoder.next_message()? {
                if incoming.send(wrap(message)).await.is_err() {
                    return anyhow::Ok(());
                }
            }
        }
    };
    let result = tokio::select! {
        result = writer => result,
        result = reader => result,
    };
    connection.close(0u32.into(), b"done");
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_sync::protocol::encode;

    fn dev(id: &str) -> DeviceId {
        DeviceId::new(id).unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dial_accept_and_exchange_frames_over_loopback() {
        let (a, b) = (dev("aaaa"), dev("bbbb"));
        let ea = bind(&LookupOpts::loopback()).await.unwrap();
        let eb = bind(&LookupOpts::loopback()).await.unwrap();
        let a_id = ea.id();

        let accepting = {
            let (eb, b, a) = (eb.clone(), b.clone(), a.clone());
            tokio::spawn(async move {
                let incoming = eb.accept().await.unwrap();
                accept(incoming, &b, move |id| (id == a_id).then(|| a.clone())).await
            })
        };
        let link_a = dial(&ea, eb.addr(), &a, &b).await.unwrap();
        let (claimed, link_b) = accepting.await.unwrap().unwrap();
        assert_eq!(claimed, a);

        let (to_b, out_a) = mpsc::unbounded_channel();
        let (sink_a, _ignored) = mpsc::channel::<Message>(8);
        tokio::spawn(drive(link_a, out_a, Default::default(), sink_a, |message| message));
        let (got_tx, mut got_rx) = mpsc::channel(8);
        let (_keep, out_b) = mpsc::unbounded_channel::<(Vec<u8>, usize)>();
        tokio::spawn(drive(link_b, out_b, Default::default(), got_tx, |message| message));
        to_b.send((encode(&Message::Ping).unwrap(), 0)).unwrap();
        let big = Message::ChunkResponse {
            id: 9,
            data: Some(vec![7; 200_000]),
        };
        to_b.send((encode(&big).unwrap(), 0)).unwrap();
        assert_eq!(got_rx.recv().await, Some(Message::Ping));
        assert_eq!(got_rx.recv().await, Some(big));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn accept_refuses_an_endpoint_the_mesh_does_not_list() {
        let (a, b) = (dev("aaaa"), dev("bbbb"));
        let ea = bind(&LookupOpts::loopback()).await.unwrap();
        let eb = bind(&LookupOpts::loopback()).await.unwrap();
        let accepting = {
            let (eb, b) = (eb.clone(), b.clone());
            tokio::spawn(async move {
                let incoming = eb.accept().await.unwrap();
                accept(incoming, &b, |_| None).await
            })
        };
        let dialed = dial(&ea, eb.addr(), &a, &b).await;
        assert!(accepting.await.unwrap().is_err());
        assert!(dialed.is_err(), "the dialer gets no answer from a refusing peer");
    }
}
