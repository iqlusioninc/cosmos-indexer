//! Publication semantics shared by the bridge and the synthetic tail loader.
use async_nats::{
    HeaderMap,
    jetstream::{
        self,
        context::{PublishError, PublishErrorKind},
        publish::PublishAck,
    },
};
use prost::bytes::Bytes;
use std::time::Duration;

// A broker can have a metadata leader before the routes for the stream
// have converged. Keep the exact message ID and bytes until a PubAck. The
// retry window stays well inside the ten-minute stream deduplication window.
pub async fn publish(
    js: &jetstream::Context,
    subject: &'static str,
    headers: HeaderMap,
    payload: Bytes,
) -> Result<PublishAck, PublishError> {
    let started = std::time::Instant::now();
    let mut delay = Duration::from_millis(100);
    loop {
        let result = match js
            .publish_with_headers(subject, headers.clone(), payload.clone())
            .await
        {
            Ok(future) => future.await,
            Err(error) => Err(error),
        };
        let Err(ref error) = result else {
            return result;
        };
        if !matches!(
            error.kind(),
            PublishErrorKind::StreamNotFound
                | PublishErrorKind::TimedOut
                | PublishErrorKind::BrokenPipe
                | PublishErrorKind::MaxAckPending
        ) || started.elapsed() + delay > Duration::from_secs(20)
        {
            return result;
        }
        eprintln!(
            "JetStream publish retry for {subject}: {:?} in {delay:?}",
            error.kind()
        );
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}
