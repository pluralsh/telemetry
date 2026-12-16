// Copyright 2026 Plural, Inc.
//
// SPDX-License-Identifier: AGPL-3.0-only

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    File,
    Directory,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Inode {
    pub id: Uuid,
    pub tenant: String,
    pub kind: FileKind,
    pub mode: u32,
    pub size: u64,
    pub atime: f64,
    pub mtime: f64,
    pub ctime: f64,
    pub head: Option<Uuid>,
    pub generation_count: u64,
}

impl Inode {
    pub(crate) fn directory(id: Uuid, tenant: String, now: f64) -> Self {
        Self {
            id,
            tenant,
            kind: FileKind::Directory,
            mode: 0o040_755,
            size: 4096,
            atime: now,
            mtime: now,
            ctime: now,
            head: None,
            generation_count: 0,
        }
    }

    pub(crate) fn file(id: Uuid, tenant: String, now: f64) -> Self {
        Self {
            id,
            tenant,
            kind: FileKind::File,
            mode: 0o100_644,
            size: 0,
            atime: now,
            mtime: now,
            ctime: now,
            head: None,
            generation_count: 0,
        }
    }
}

/// An immutable slice of file content. A file is the concatenation of its
/// generation chain, oldest first.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Generation {
    pub inode_id: Uuid,
    pub id: Uuid,
    pub previous: Option<Uuid>,
    pub byte_len: u64,
    pub content: Content,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum Content {
    /// Bytes live in the metastore under the generation's content key.
    Inline,
    /// Bytes live in the blob store.
    Blob { id: Uuid },
}

/// A blob committed locally that has not reached the remote store yet.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct PendingBlob {
    pub size: u64,
}

/// A blob no generation references any more, deleted after the grace period.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct DeadBlob {
    pub deleted_at: f64,
}

/// An unreferenced run of a generation chain: `head` back to, but not
/// including, `stop` (the rest of the chain when `stop` is `None`).
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct GarbageMarker {
    pub inode_id: Uuid,
    pub head: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<Uuid>,
}

/// A directory a recursive delete has unlinked from its parent. Its inode is
/// already gone; the entries beneath it are deleted in the background.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct DetachedTree {
    pub inode_id: Uuid,
}

impl GarbageMarker {
    pub(crate) fn chain(inode: &Inode) -> Option<Self> {
        inode.head.map(|head| Self {
            inode_id: inode.id,
            head,
            stop: None,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct FileStat {
    pub kind: FileKind,
    pub mode: u32,
    pub size: u64,
    pub atime: f64,
    pub mtime: f64,
    pub ctime: f64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectoryEntry {
    pub path: String,
    pub name: String,
    pub kind: FileKind,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileHandle {
    pub tenant: String,
    pub path: String,
    pub mode: String,
    pub position: u64,
}

/// Acknowledgement level for mutations.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Durability {
    /// Applied in memory; blob bytes are written but not fsynced.
    Applied,
    /// Blob bytes are fsynced locally and the metastore WAL is flushed (to
    /// local disk when `metastore_wal_path` is set).
    #[default]
    Written,
    /// As `Written`, and blob bytes have been uploaded to the remote store.
    Durable,
}
