use std::{
    fmt::Debug,
    ops::{Deref, DerefMut},
};

use super::{AckResponder, RawClient};
use crate::{Event, Payload};

pub(crate) type SocketCallback = Box<dyn FnMut(Payload, RawClient) + Send>;
pub(crate) type SocketEventCallback =
    Box<dyn FnMut(Payload, RawClient, Option<AckResponder>) + Send>;
pub(crate) type SocketAnyCallback = Box<dyn FnMut(Event, Payload, RawClient) + Send>;

pub(crate) struct Callback<T> {
    inner: T,
}

impl<T> Debug for Callback<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Callback")
    }
}

impl<F: ?Sized> Deref for Callback<Box<F>> {
    type Target = F;

    fn deref(&self) -> &Self::Target {
        self.inner.as_ref()
    }
}

impl<F: ?Sized> DerefMut for Callback<Box<F>> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.inner.as_mut()
    }
}

impl<T> Callback<T> {
    pub(crate) fn boxed(inner: T) -> Self {
        Self { inner }
    }
}

impl Callback<SocketCallback> {
    pub(crate) fn new(callback: impl FnMut(Payload, RawClient) + Send + 'static) -> Self {
        Self::boxed(Box::new(callback))
    }
}

impl Callback<SocketAnyCallback> {
    pub(crate) fn new(callback: impl FnMut(Event, Payload, RawClient) + Send + 'static) -> Self {
        Self::boxed(Box::new(callback))
    }
}
