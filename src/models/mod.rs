//! Core domain models for Iris events, messages, rooms, users, and contexts.

mod context;
mod event;
mod message;
mod room;
mod user;

pub use context::{AppContext, ChatContext, CommandInfo, ErrorContext, StateMap};
pub(crate) use context::{ConcurrencyPermitSlot, ExclusiveWaiters};
pub use event::{EventKind, MessageExtension, MessageType, OPEN_CHAT_BIT, RawIrisEvent};
pub use message::{ChatImage, FeedEvent, FeedMember, FileAttachment, Message};
pub use room::{Room, RoomType};
pub use user::{Avatar, MemberType, User};
