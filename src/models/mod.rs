//! Core domain models for Iris events, messages, rooms, users, and contexts.

mod context;
mod event;
mod message;
mod room;
mod user;

pub use context::{AppContext, ChatContext, CommandInfo, ErrorContext, StateMap};
pub use event::{EventKind, MessageExtension, MessageType, RawIrisEvent, OPEN_CHAT_BIT};
pub use message::{ChatImage, Message};
pub use room::Room;
pub use user::{Avatar, MemberType, User};
