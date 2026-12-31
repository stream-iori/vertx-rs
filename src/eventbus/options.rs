use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// Ordered message headers. Keys are case-sensitive and can have multiple values.
/// Clones share the entries until modified. Empty headers need no allocation.
/// The optional Arc also keeps the header field in each message one pointer wide.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Headers(Option<Arc<Vec<(String, String)>>>);

impl Headers {
    /// Creates an empty header collection.
    pub const fn new() -> Self {
        Self(None)
    }

    fn entries(&self) -> &[(String, String)] {
        self.0.as_deref().map_or(&[], Vec::as_slice)
    }

    fn entries_mut(&mut self) -> &mut Vec<(String, String)> {
        Arc::make_mut(self.0.get_or_insert_with(Arc::default))
    }

    /// Appends a value, retaining any earlier entries with the same key.
    pub fn append(&mut self, key: impl Into<String>, value: impl Into<String>) {
        let entry = (key.into(), value.into());
        self.entries_mut().push(entry);
    }

    /// Replaces all values for the key and appends the replacement at the end.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        let key = key.into();
        let value = value.into();
        let entries = self.entries_mut();
        entries.retain(|(k, _)| k != &key);
        entries.push((key, value));
    }

    /// Returns the first value for a case-sensitive key.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries()
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    /// Iterates over values for a case-sensitive key in insertion order.
    ///
    /// Each value borrows only from the headers. The iterator also borrows
    /// the key, so the key must remain alive while iterating.
    ///
    /// ```compile_fail,E0597
    /// use vertx_rs::eventbus::Headers;
    ///
    /// let headers = Headers::new();
    /// let mut values = {
    ///     let key = String::from("tag");
    ///     headers.get_all(&key)
    /// };
    /// let _ = values.next();
    /// ```
    pub fn get_all(&self, key: &str) -> impl Iterator<Item = &str> {
        self.entries()
            .iter()
            .filter(move |(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    /// Iterates over all header entries in insertion order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries().iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// Returns the entry count, including duplicate keys.
    pub fn len(&self) -> usize {
        self.entries().len()
    }

    /// Reports whether there are any header entries.
    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }
}

impl From<HashMap<String, String>> for Headers {
    fn from(m: HashMap<String, String>) -> Self {
        m.into_iter().collect()
    }
}

impl FromIterator<(String, String)> for Headers {
    fn from_iter<T: IntoIterator<Item = (String, String)>>(iter: T) -> Self {
        let entries: Vec<_> = iter.into_iter().collect();
        Self((!entries.is_empty()).then(|| Arc::new(entries)))
    }
}

/// Headers attached to a message sent without awaiting a reply, or to a reply.
#[derive(Debug, Clone, Default)]
#[must_use = "options take effect only when passed to an operation"]
pub struct DeliveryOptions {
    headers: Headers,
}

impl DeliveryOptions {
    /// Creates delivery options with no headers.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a header without replacing existing values.
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.append(key, value);
        self
    }

    /// Replaces the entire set of headers.
    pub fn with_headers(mut self, headers: impl Into<Headers>) -> Self {
        self.headers = headers.into();
        self
    }

    /// Returns the headers to attach to the message.
    pub fn headers(&self) -> &Headers {
        &self.headers
    }

    pub(crate) fn into_headers(self) -> Headers {
        self.headers
    }
}

/// Headers and the total deadline for a request, including admission and reply.
#[derive(Debug, Clone)]
#[must_use = "options take effect only when passed to a request"]
pub struct RequestOptions {
    timeout: Duration,
    delivery: DeliveryOptions,
}

impl Default for RequestOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            delivery: DeliveryOptions::default(),
        }
    }
}

impl RequestOptions {
    /// Creates request options with the default 30-second timeout and empty headers.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the time budget for both queue admission and receiving a reply.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Appends a request header, allowing duplicate keys.
    pub fn with_header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.delivery = self.delivery.with_header(key, value);
        self
    }

    /// Replaces all request headers.
    pub fn with_headers(mut self, headers: impl Into<Headers>) -> Self {
        self.delivery = self.delivery.with_headers(headers);
        self
    }

    /// Returns the total request timeout.
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Returns the headers to send with the request.
    pub fn headers(&self) -> &Headers {
        self.delivery.headers()
    }

    pub(crate) fn into_headers(self) -> Headers {
        self.delivery.into_headers()
    }
}
