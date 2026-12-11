//! One batch of observations, returned through an EventBus request.
use std::sync::Mutex;
use vertx_rs::{Result, TypedReplyHandle};

pub struct Batch<T> {
    size: usize,
    state: Mutex<State<T>>,
}

struct State<T> {
    values: Vec<T>,
    reply: Option<TypedReplyHandle<Vec<T>>>,
    collected: bool,
}

impl<T: Send + 'static> Batch<T> {
    pub fn new(size: usize) -> Self {
        Self {
            size,
            state: Mutex::new(State {
                values: Vec::with_capacity(size),
                reply: None,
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
        Self::reply(ready)
    }

    pub fn collect(&self, reply: TypedReplyHandle<Vec<T>>) -> Result<()> {
        let ready = {
            let mut state = self.state.lock().unwrap();
            if state.collected || state.reply.is_some() {
                drop(state);
                return super::ignore_late_reply(reply.fail(409, "batch already requested"));
            }
            state.reply = Some(reply);
            self.take_ready(&mut state)
        };
        Self::reply(ready)
    }

    fn take_ready(&self, state: &mut State<T>) -> Option<(TypedReplyHandle<Vec<T>>, Vec<T>)> {
        if state.values.len() == self.size {
            let reply = state.reply.take()?;
            state.collected = true;
            Some((reply, std::mem::take(&mut state.values)))
        } else {
            None
        }
    }

    fn reply(ready: Option<(TypedReplyHandle<Vec<T>>, Vec<T>)>) -> Result<()> {
        if let Some((reply, values)) = ready {
            super::ignore_late_reply(reply.reply(values))?;
        }
        Ok(())
    }
}
