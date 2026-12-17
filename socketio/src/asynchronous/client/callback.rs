use futures_util::future::BoxFuture;
use std::{
    fmt::Debug,
    ops::{Deref, DerefMut},
};

use crate::{Event, Payload};

use super::client::{AckResponder, Client, ReconnectSettings};

/// Internal type, provides a way to store futures and return them in a boxed manner.
pub(crate) type DynAsyncCallback =
    Box<dyn FnMut(Payload, Client) -> BoxFuture<'static, ()> + 'static + Send + Sync>;

pub(crate) type DynAsyncEventCallback =
    Box<dyn FnMut(Payload, Client, Option<AckResponder>) -> BoxFuture<'static, ()> + Send + Sync>;

pub(crate) type DynAsyncAnyCallback =
    Box<dyn FnMut(Event, Payload, Client) -> BoxFuture<'static, ()> + 'static + Send + Sync>;

pub(crate) type DynAsyncReconnectSettingsCallback =
    Box<dyn FnMut() -> BoxFuture<'static, ReconnectSettings> + 'static + Send + Sync>;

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

impl Callback<DynAsyncCallback> {
    pub(crate) fn new<T>(callback: T) -> Self
    where
        T: FnMut(Payload, Client) -> BoxFuture<'static, ()> + 'static + Sync + Send,
    {
        Callback {
            inner: Box::new(callback),
        }
    }
}

impl Callback<DynAsyncAnyCallback> {
    pub(crate) fn new<T>(callback: T) -> Self
    where
        T: FnMut(Event, Payload, Client) -> BoxFuture<'static, ()> + 'static + Sync + Send,
    {
        Callback {
            inner: Box::new(callback),
        }
    }
}

impl Callback<DynAsyncReconnectSettingsCallback> {
    pub(crate) fn new<T>(callback: T) -> Self
    where
        T: FnMut() -> BoxFuture<'static, ReconnectSettings> + 'static + Sync + Send,
    {
        Callback {
            inner: Box::new(callback),
        }
    }
}
