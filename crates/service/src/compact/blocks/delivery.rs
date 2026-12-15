//! Drop the buffered chunk and range slot even if the transport stops polling.

use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use tokio::{task::JoinHandle, time::Instant};
use tokio_stream::Stream;
use tonic::Status;
use tracing::Instrument;
use ztreamer_protocol::RpcStream;

// Allow short periods of transport backpressure, including on mobile connections.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

struct Delivery<T> {
    stream: Option<RpcStream<T>>,
    deadline: Option<Instant>,
}

struct RangeStream<T> {
    delivery: Arc<Mutex<Delivery<T>>>,
    timer: JoinHandle<()>,
    done: bool,
}

impl<T> Drop for RangeStream<T> {
    fn drop(&mut self) {
        self.timer.abort();
    }
}

impl<T> Stream for RangeStream<T> {
    type Item = Result<T, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let this = &mut *self;
        let mut delivery = this.delivery.lock().unwrap();
        if delivery.deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            delivery.stream = None;
        }
        let Some(stream) = &mut delivery.stream else {
            this.done = true;
            return Poll::Ready(Some(Err(Status::deadline_exceeded("block range reader idle"))));
        };
        let next = stream.as_mut().poll_next(cx);
        match &next {
            // The server is still fetching a block. Only time the wait for the next client poll.
            Poll::Pending => delivery.deadline = None,
            Poll::Ready(Some(Ok(_))) => delivery.deadline = Some(Instant::now() + IDLE_TIMEOUT),
            Poll::Ready(_) => {
                delivery.stream = None;
                this.timer.abort();
                this.done = true;
            }
        }
        next
    }
}

pub(crate) fn with_idle_timeout<T: Send + 'static>(stream: RpcStream<T>) -> RpcStream<T> {
    let mut wake = Instant::now() + IDLE_TIMEOUT;
    let delivery = Arc::new(Mutex::new(Delivery { stream: Some(stream), deadline: Some(wake) }));
    // A timeout inside poll_next alone cannot release a stream that is never polled again.
    let weak = Arc::downgrade(&delivery);
    // Abort is asynchronous. Link the timer to the request without delaying the
    // request's close event until Tokio next schedules the cancelled task.
    let span = tracing::trace_span!(parent: None, "range.delivery");
    span.follows_from(tracing::Span::current());
    let timer = tokio::spawn(
        async move {
            loop {
                tokio::time::sleep_until(wake).await;
                let Some(delivery) = weak.upgrade() else { return };
                let mut delivery = delivery.lock().unwrap();
                let now = Instant::now();
                wake = delivery.deadline.unwrap_or(now + IDLE_TIMEOUT);
                if now >= wake {
                    delivery.stream = None;
                    return;
                }
            }
        }
        .instrument(span),
    );
    Box::pin(RangeStream { delivery, timer, done: false })
}
