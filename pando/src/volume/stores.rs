//! The options of `docker volume create -d pando`: the volume's store, its branch, and where the
//! branch starts.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};

/// Where a new volume's branch starts when the store does not hold it yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Start {
    /// The branch must be in the store already.
    Existing,
    /// A copy of this branch.
    Branch(String),
    /// A copy of this checkpoint.
    Checkpoint(String),
    /// An empty branch of this many bytes, with an ext4 file system made at the first mount.
    Size(u64),
}

/// The options of `docker volume create -d pando`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CreateOptions {
    /// The store, whose `pando serve` listens on `<serve>/<store>.sock`.
    pub(crate) store: String,
    /// The branch that holds the volume.
    pub(crate) branch: String,
    pub(crate) start: Start,
}

/// Parses the options of a new volume `name`: `store` (required), `branch` (the volume's name
/// unless given), and at most one of `from`, `checkpoint` and `size`.
pub(crate) fn create_options(name: &str, opts: &BTreeMap<String, String>) -> Result<CreateOptions> {
    for k in opts.keys() {
        if !["store", "branch", "from", "checkpoint", "size"].contains(&k.as_str()) {
            bail!("Unknown option {k:?}. Use store, branch, from, checkpoint or size.");
        }
    }
    let store = opts
        .get("store")
        .context("Specify a store with -o store=<name>.")?;
    valid("store", store)?;
    let branch = opts.get("branch").map_or(name, String::as_str);
    valid("branch", branch)?;
    let mut starts = Vec::new();
    if let Some(b) = opts.get("from") {
        valid("from", b)?;
        starts.push(Start::Branch(b.clone()));
    }
    if let Some(c) = opts.get("checkpoint") {
        valid("checkpoint", c)?;
        starts.push(Start::Checkpoint(c.clone()));
    }
    if let Some(s) = opts.get("size") {
        let n = crate::parse_size(s)?;
        if n == 0 {
            bail!("Volume size must be greater than zero.");
        }
        starts.push(Start::Size(n));
    }
    if starts.len() > 1 {
        bail!("Specify at most one of from, checkpoint or size.");
    }
    Ok(CreateOptions {
        store: store.clone(),
        branch: branch.to_owned(),
        start: starts.pop().unwrap_or(Start::Existing),
    })
}

/// Fails unless `v` is a name Docker would give a volume: letters, digits, `_`, `.` and `-`,
/// starting with a letter or digit, at most 128 bytes. Store, branch, volume and checkpoint
/// names become file names and store keys, so none may hold a `/`.
pub(crate) fn valid(what: &str, v: &str) -> Result<()> {
    let first_ok = v.chars().next().is_some_and(|c| c.is_ascii_alphanumeric());
    let rest_ok = v
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'));
    if !first_ok || !rest_ok || v.len() > 128 {
        bail!(
            "Invalid {what} name {v:?}. Start with an ASCII letter or digit. Use up to 128 ASCII \
             letters, digits, underscores, periods or hyphens."
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(kv: &[(&str, &str)]) -> BTreeMap<String, String> {
        kv.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect()
    }

    #[test]
    fn options_name_the_store_and_where_the_branch_starts() {
        let o = create_options("task-1", &opts(&[("store", "pando-eu"), ("checkpoint", "c1")])).unwrap();
        assert_eq!(
            o,
            CreateOptions {
                store: "pando-eu".into(),
                branch: "task-1".into(),
                start: Start::Checkpoint("c1".into()),
            }
        );
        let o = create_options("v", &opts(&[("store", "s"), ("branch", "b"), ("size", "1G")])).unwrap();
        assert_eq!((o.branch.as_str(), o.start), ("b", Start::Size(1 << 30)));
        let o = create_options("v", &opts(&[("store", "s"), ("from", "main")])).unwrap();
        assert_eq!(o.start, Start::Branch("main".into()));
        let o = create_options("v", &opts(&[("store", "s")])).unwrap();
        assert_eq!(o.start, Start::Existing);
    }

    #[test]
    fn bad_options_are_refused() {
        assert!(create_options("v", &opts(&[])).is_err(), "no store");
        assert!(create_options("v", &opts(&[("store", "s"), ("from", "a"), ("size", "1G")])).is_err());
        assert!(create_options("v", &opts(&[("store", "s"), ("size", "0")])).is_err());
        assert!(create_options("v", &opts(&[("store", "s"), ("bytes", "1G")])).is_err());
        assert!(create_options("v", &opts(&[("store", "../etc")])).is_err());
        assert!(create_options("v", &opts(&[("store", "s"), ("checkpoint", "a/b")])).is_err());
    }

    #[test]
    fn names_are_what_docker_takes_and_never_a_path() {
        for ok in ["v", "task-1", "a.b_c", "0x"] {
            valid("volume", ok).unwrap();
        }
        for bad in ["", ".hidden", "-x", "a/b", "..", "a b", &"x".repeat(129)] {
            assert!(valid("volume", bad).is_err(), "{bad:?}");
        }
    }
}
