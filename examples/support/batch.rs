//! One batch of observations, returned through an EventBus request.
use std::sync::Mutex;
use vertx_rs::{Result, eventbus::ReplySender};

pub struct Batch<T> {
    size: usize,
    state: Mutex<State<T>>,
}

struct State<T> {
    values: Vec<T>,
    reply_sender: Option<ReplySender<Vec<T>>>,
    collected: bool,
}

impl<T: Send + 'static> Batch<T> {
    pub fn new(size: usize) -> Self {
        Self {
            size,
            state: Mutex::new(State {
                values: Vec::with_capacity(size),
                reply_sender: None,
                collected: false,
            }),
        }
    }

    pub fn record(&self, value: T) -> Result<()> {
        let ready = {
            let mut state = self.state.lock().unwrap();
            if state.collected || state.values.len() == self.size {
                return Ok(());
            }
            state.values.push(value);
            self.take_ready(&mut state)
        };
        Self::send_if_ready(ready)
    }

    pub fn collect(&self, reply_sender: ReplySender<Vec<T>>) -> Result<()> {
        let ready = {
            let mut state = self.state.lock().unwrap();
            if state.collected || state.reply_sender.is_some() {
                drop(state);
                return super::ignore_late_reply(reply_sender.fail(409, "batch already requested"));
            }
            state.reply_sender = Some(reply_sender);
            self.take_ready(&mut state)
        };
        Self::send_if_ready(ready)
    }

    fn take_ready(&self, state: &mut State<T>) -> Option<(ReplySender<Vec<T>>, Vec<T>)> {
        if state.values.len() == self.size {
            let reply_sender = state.reply_sender.take()?;
            state.collected = true;
            Some((reply_sender, std::mem::take(&mut state.values)))
        } else {
            None
        }
    }

    fn send_if_ready(ready: Option<(ReplySender<Vec<T>>, Vec<T>)>) -> Result<()> {
        if let Some((reply_sender, values)) = ready {
            super::ignore_late_reply(reply_sender.send(values))?;
        }
        Ok(())
    }
}
