// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Event loop infrastructure for asynchronous message processing.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::FutureExt;
use log::{error, info};
use tokio::sync::mpsc;

use crate::error::{BallistaError, Result};
use crate::utils::panic_payload_message;

/// Trait defining actions to be performed in response to events in an event loop.
#[async_trait::async_trait]
pub trait EventAction<E>: Send + Sync {
    /// Called when the event loop starts.
    fn on_start(&self);

    /// Called when the event loop stops.
    fn on_stop(&self);

    /// Called when an event is received. Processes the event and optionally sends new events.
    async fn on_receive(
        &self,
        event: E,
        tx_event: &mpsc::Sender<E>,
        rx_event: &mpsc::Receiver<E>,
    ) -> Result<()>;

    /// Called when an error occurs during event processing.
    fn on_error(&self, error: BallistaError);
}

/// An asynchronous event loop that processes events through a channel.
#[derive(Clone)]
pub struct EventLoop<E> {
    /// The name of this event loop for logging purposes.
    pub name: String,
    /// The buffer size for the event channel.
    pub buffer_size: usize,
    stopped: Arc<AtomicBool>,
    action: Arc<dyn EventAction<E>>,
    tx_event: Option<mpsc::Sender<E>>,
}

impl<E: Send + 'static> EventLoop<E> {
    /// Creates a new event loop with the specified name, buffer size, and action handler.
    pub fn new(
        name: String,
        buffer_size: usize,
        action: Arc<dyn EventAction<E>>,
    ) -> Self {
        Self {
            name,
            buffer_size,
            stopped: Arc::new(AtomicBool::new(false)),
            action,
            tx_event: None,
        }
    }

    fn run(&self, mut rx_event: mpsc::Receiver<E>) {
        assert!(
            self.tx_event.is_some(),
            "The event sender should be initialized first!"
        );
        let tx_event = self.tx_event.as_ref().unwrap().clone();
        let name = self.name.clone();
        let stopped = self.stopped.clone();
        let action = self.action.clone();
        tokio::spawn(async move {
            info!("Starting the event loop {name}");
            while !stopped.load(Ordering::SeqCst) {
                if let Some(event) = rx_event.recv().await {
                    // A panic while handling one event must not end the loop:
                    // nothing else drains the channel, so every later event
                    // would fail with "channel closed".
                    let handled = AssertUnwindSafe(async {
                        if let Err(e) =
                            action.on_receive(event, &tx_event, &rx_event).await
                        {
                            error!("Fail to process event due to {e}");
                            action.on_error(e);
                        }
                    })
                    .catch_unwind()
                    .await;
                    if let Err(panic) = handled {
                        let message = panic_payload_message(panic);
                        // Logging can be what panicked (for example a failed
                        // write to a full disk), so don't let it end the loop.
                        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| {
                            action.on_error(BallistaError::Internal(format!(
                                "event loop {name} caught a panic while handling an event: {message}"
                            )));
                        }));
                    }
                } else {
                    info!("Event Channel closed, shutting down");
                    break;
                }
            }
            info!("The event loop {name} has been stopped");
        });
    }

    /// Starts the event loop, spawning a background task to process events.
    pub fn start(&mut self) -> Result<()> {
        if self.stopped.load(Ordering::SeqCst) {
            return Err(BallistaError::General(format!(
                "{} has already been stopped",
                self.name
            )));
        }
        self.action.on_start();

        let (tx_event, rx_event) = mpsc::channel::<E>(self.buffer_size);
        self.tx_event = Some(tx_event);
        self.run(rx_event);

        Ok(())
    }

    /// Stops the event loop.
    pub fn stop(&self) {
        if !self.stopped.swap(true, Ordering::SeqCst) {
            self.action.on_stop();
        } else {
            // Keep quiet to allow calling `stop` multiple times.
        }
    }

    /// Returns an event sender for posting events to this loop.
    pub fn get_sender(&self) -> Result<EventSender<E>> {
        Ok(EventSender {
            tx_event: self.tx_event.as_ref().cloned().ok_or_else(|| {
                BallistaError::General("Event sender not exist!!!".to_string())
            })?,
        })
    }
}

/// A sender handle for posting events to an event loop.
#[derive(Clone)]
pub struct EventSender<E> {
    tx_event: mpsc::Sender<E>,
}

impl<E> EventSender<E> {
    /// Creates a new event sender wrapping the given channel sender.
    pub fn new(tx_event: mpsc::Sender<E>) -> Self {
        Self { tx_event }
    }

    /// Posts an event to the event loop asynchronously.
    pub async fn post_event(&self, event: E) -> Result<()> {
        self.tx_event
            .send(event)
            .await
            .map_err(|e| BallistaError::General(format!("Fail to send event due to {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::time::Duration;

    /// Panics on event 0 and records every other event it handles.
    struct PanicOnZero {
        handled: Mutex<Vec<u32>>,
        errors: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl EventAction<u32> for PanicOnZero {
        fn on_start(&self) {}
        fn on_stop(&self) {}

        async fn on_receive(
            &self,
            event: u32,
            _tx_event: &mpsc::Sender<u32>,
            _rx_event: &mpsc::Receiver<u32>,
        ) -> Result<()> {
            if event == 0 {
                panic!("boom {event}");
            }
            self.handled.lock().unwrap().push(event);
            Ok(())
        }

        fn on_error(&self, error: BallistaError) {
            self.errors.lock().unwrap().push(error.to_string());
        }
    }

    #[tokio::test]
    async fn panic_in_handler_does_not_stop_the_loop() {
        let action = Arc::new(PanicOnZero {
            handled: Mutex::new(vec![]),
            errors: Mutex::new(vec![]),
        });
        let mut event_loop: EventLoop<u32> =
            EventLoop::new("test".to_string(), 16, action.clone());
        event_loop.start().unwrap();
        let sender = event_loop.get_sender().unwrap();

        sender.post_event(0).await.unwrap();
        sender.post_event(1).await.unwrap();

        tokio::time::timeout(Duration::from_secs(10), async {
            while action.handled.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the loop stopped handling events after a panic");
        assert_eq!(*action.handled.lock().unwrap(), vec![1]);
        let errors = action.errors.lock().unwrap();
        assert_eq!(errors.len(), 1);
        assert!(errors[0].contains("boom 0"), "{errors:?}");
        event_loop.stop();
    }
}
