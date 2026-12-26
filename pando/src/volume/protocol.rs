//! The routes of the two sockets: Docker's volume plugin API on the plugin socket, and the
//! checkpoint calls of `pando volume` on the control socket, each mapped onto a [`Driver`].
//!
//! Docker's calls answer with the JSON its API names and, when they fail, with status 500 and
//! `{"Err": "<why>"}`. The control calls answer with JSON lines, the events docs/cli.md lists,
//! and when they fail with status 500 and one `error` event.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use super::http::{Answer, Caller, Request};
use crate::exit::{Failure, Reason};

/// A volume as Docker's `Get` and `List` report it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Info {
    pub(crate) name: String,
    /// Where it is mounted, while it is.
    pub(crate) mountpoint: Option<PathBuf>,
    /// What `docker volume inspect` shows as its status.
    pub(crate) status: Value,
}

/// What the plugin does for each call. A call given its [`Caller`] stops waiting once the
/// caller has left, and then changes nothing the caller would have to undo.
pub(crate) trait Driver: Send + Sync + 'static {
    fn create(
        &self,
        name: &str,
        opts: &BTreeMap<String, String>,
        caller: &Caller,
    ) -> impl Future<Output = Result<()>> + Send;
    fn remove(&self, name: &str) -> impl Future<Output = Result<()>> + Send;
    /// Mounts the volume for the mount `id` and returns where.
    fn mount(&self, name: &str, id: &str, caller: &Caller) -> impl Future<Output = Result<PathBuf>> + Send;
    fn unmount(&self, name: &str, id: &str) -> impl Future<Output = Result<()>> + Send;
    /// The volume as last recorded, without waiting for a call in progress.
    fn get(&self, name: &str) -> Result<Info>;
    fn list(&self) -> Result<Vec<Info>>;
    /// Takes checkpoint `checkpoint` of the volume; the `checkpointed` event.
    fn checkpoint(
        &self,
        volume: &str,
        checkpoint: &str,
        caller: &Caller,
    ) -> impl Future<Output = Result<Value>> + Send;
    /// The `deleted-checkpoint` event.
    fn delete_checkpoint(&self, store: &str, checkpoint: &str) -> impl Future<Output = Result<Value>> + Send;
    /// One `checkpoint` event per checkpoint of the store.
    fn checkpoints(&self, store: &str) -> impl Future<Output = Result<Vec<Value>>> + Send;
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Named {
    name: String,
    #[serde(default, rename = "ID")]
    id: String,
    #[serde(default)]
    opts: Option<BTreeMap<String, String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct CheckpointCall {
    #[serde(default)]
    volume: String,
    #[serde(default)]
    store: String,
    #[serde(default)]
    checkpoint: String,
}

fn body<T: DeserializeOwned>(req: &Request) -> Result<T> {
    let b: &[u8] = if req.body.is_empty() { b"{}" } else { &req.body };
    serde_json::from_slice(b).with_context(|| format!("the body of {}", req.path))
}

fn answer(status: u16, v: &Value) -> Answer {
    Answer {
        status,
        body: v.to_string().into_bytes(),
    }
}

fn docker_err(e: &anyhow::Error) -> Answer {
    let prefix = match Reason::of(e) {
        Some(Reason::CheckpointNotFound) => "[pando:checkpoint-not-found] ",
        _ => "",
    };
    answer(500, &json!({"Err": format!("{prefix}{e:#}")}))
}

fn mountpoint(p: Option<&PathBuf>) -> String {
    p.map_or_default(|p| p.display().to_string())
}

fn info(i: &Info) -> Value {
    json!({"Name": i.name, "Mountpoint": mountpoint(i.mountpoint.as_ref()), "Status": i.status})
}

/// Answers one call of Docker's volume plugin API.
pub(crate) async fn docker<D: Driver>(d: &D, req: Request, caller: &Caller) -> Answer {
    let r: Result<Value> = async {
        Ok(match req.path.as_str() {
            "/Plugin.Activate" => json!({"Implements": ["VolumeDriver"]}),
            "/VolumeDriver.Capabilities" => json!({"Capabilities": {"Scope": "local"}}),
            "/VolumeDriver.Create" => {
                let b: Named = body(&req)?;
                d.create(&b.name, &b.opts.unwrap_or_default(), caller).await?;
                json!({"Err": ""})
            }
            "/VolumeDriver.Remove" => {
                let b: Named = body(&req)?;
                d.remove(&b.name).await?;
                json!({"Err": ""})
            }
            "/VolumeDriver.Mount" => {
                let b: Named = body(&req)?;
                let p = d.mount(&b.name, &b.id, caller).await?;
                json!({"Mountpoint": p, "Err": ""})
            }
            "/VolumeDriver.Unmount" => {
                let b: Named = body(&req)?;
                d.unmount(&b.name, &b.id).await?;
                json!({"Err": ""})
            }
            "/VolumeDriver.Path" => {
                let b: Named = body(&req)?;
                let i = d.get(&b.name)?;
                json!({"Mountpoint": mountpoint(i.mountpoint.as_ref()), "Err": ""})
            }
            "/VolumeDriver.Get" => {
                let b: Named = body(&req)?;
                json!({"Volume": info(&d.get(&b.name)?), "Err": ""})
            }
            "/VolumeDriver.List" => {
                let all: Vec<Value> = d.list()?.iter().map(info).collect();
                json!({"Volumes": all, "Err": ""})
            }
            other => {
                return Err(anyhow::anyhow!("{other} is not a call of the volume plugin API"));
            }
        })
    }
    .await;
    match r {
        Ok(v) => answer(200, &v),
        Err(e) => {
            if req.path != "/VolumeDriver.Get" {
                eprintln!("{}: {e:#}", req.path);
            }
            docker_err(&e)
        }
    }
}

/// Answers one call on the control socket.
pub(crate) async fn control<D: Driver>(d: &D, req: Request, caller: &Caller) -> Answer {
    let r: Result<Vec<Value>> = async {
        let b: CheckpointCall = body(&req)?;
        let need = |what: &str, v: &str| {
            if v.is_empty() {
                Err(anyhow::anyhow!("{} needs {what}", req.path))
            } else {
                Ok(())
            }
        };
        Ok(match req.path.as_str() {
            "/Pando.Checkpoint" => {
                need("Volume", &b.volume)?;
                need("Checkpoint", &b.checkpoint)?;
                vec![d.checkpoint(&b.volume, &b.checkpoint, caller).await?]
            }
            "/Pando.DeleteCheckpoint" => {
                need("Store", &b.store)?;
                need("Checkpoint", &b.checkpoint)?;
                vec![d.delete_checkpoint(&b.store, &b.checkpoint).await?]
            }
            "/Pando.Checkpoints" => {
                need("Store", &b.store)?;
                d.checkpoints(&b.store).await?
            }
            other => return Err(anyhow::anyhow!("{other} is not a call of the control socket")),
        })
    }
    .await;
    match r {
        Ok(events) => {
            let mut body = Vec::new();
            for e in events {
                body.extend_from_slice(e.to_string().as_bytes());
                body.push(b'\n');
            }
            Answer { status: 200, body }
        }
        Err(e) => {
            eprintln!("{}: {e:#}", req.path);
            let mut body = Failure::event(&e).to_string().into_bytes();
            body.push(b'\n');
            Answer { status: 500, body }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// A driver that records its calls and keeps its volumes in memory.
    #[derive(Default)]
    struct Fake {
        calls: Mutex<Vec<String>>,
        volumes: Mutex<BTreeMap<String, Option<PathBuf>>>,
    }

    impl Fake {
        fn called(&self, c: String) {
            self.calls.lock().unwrap().push(c);
        }
    }

    impl Driver for Fake {
        fn create(
            &self,
            name: &str,
            opts: &BTreeMap<String, String>,
            _: &Caller,
        ) -> impl Future<Output = Result<()>> {
            self.called(format!("create {name} {opts:?}"));
            let r = if name == "bad" {
                Err(anyhow::anyhow!("no store named"))
            } else {
                self.volumes.lock().unwrap().insert(name.into(), None);
                Ok(())
            };
            std::future::ready(r)
        }
        fn remove(&self, name: &str) -> impl Future<Output = Result<()>> {
            self.called(format!("remove {name}"));
            self.volumes.lock().unwrap().remove(name);
            std::future::ready(Ok(()))
        }
        fn mount(&self, name: &str, id: &str, _: &Caller) -> impl Future<Output = Result<PathBuf>> {
            self.called(format!("mount {name} {id}"));
            let p = PathBuf::from(format!("/m/{name}"));
            self.volumes.lock().unwrap().insert(name.into(), Some(p.clone()));
            std::future::ready(Ok(p))
        }
        fn unmount(&self, name: &str, id: &str) -> impl Future<Output = Result<()>> {
            self.called(format!("unmount {name} {id}"));
            self.volumes.lock().unwrap().insert(name.into(), None);
            std::future::ready(Ok(()))
        }
        fn get(&self, name: &str) -> Result<Info> {
            let v = self
                .volumes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let m = v.get(name).with_context(|| format!("no volume {name}"))?;
            Ok(Info {
                name: name.into(),
                mountpoint: m.clone(),
                status: json!({"store": "eu"}),
            })
        }
        fn list(&self) -> Result<Vec<Info>> {
            let v = self
                .volumes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Ok(v.iter()
                .map(|(n, m)| Info {
                    name: n.clone(),
                    mountpoint: m.clone(),
                    status: json!({}),
                })
                .collect())
        }
        fn checkpoint(
            &self,
            volume: &str,
            checkpoint: &str,
            _: &Caller,
        ) -> impl Future<Output = Result<Value>> {
            self.called(format!("checkpoint {volume} {checkpoint}"));
            std::future::ready(Ok(
                json!({"event": "checkpointed", "checkpoint": checkpoint, "volume": volume}),
            ))
        }
        fn delete_checkpoint(&self, store: &str, checkpoint: &str) -> impl Future<Output = Result<Value>> {
            self.called(format!("delete-checkpoint {store} {checkpoint}"));
            std::future::ready(Err(anyhow::Error::new(crate::exit::InUse("held".into()))))
        }
        fn checkpoints(&self, store: &str) -> impl Future<Output = Result<Vec<Value>>> {
            std::future::ready(Ok(vec![
                json!({"event": "checkpoint", "checkpoint": "a", "store": store}),
                json!({"event": "checkpoint", "checkpoint": "b", "store": store}),
            ]))
        }
    }

    fn req(path: &str, body: &str) -> Request {
        Request {
            path: path.into(),
            body: body.as_bytes().to_vec(),
        }
    }

    async fn call(d: &Fake, path: &str, body: &str) -> (u16, Value) {
        let a = docker(d, req(path, body), &Caller::new().1).await;
        (a.status, serde_json::from_slice(&a.body).unwrap())
    }

    #[tokio::test]
    async fn activation_names_the_volume_driver_and_a_local_scope() {
        let d = Fake::default();
        assert_eq!(
            call(&d, "/Plugin.Activate", "").await,
            (200, json!({"Implements": ["VolumeDriver"]}))
        );
        assert_eq!(
            call(&d, "/VolumeDriver.Capabilities", "{}").await,
            (200, json!({"Capabilities": {"Scope": "local"}}))
        );
    }

    #[tokio::test]
    async fn a_volume_goes_through_create_mount_unmount_and_remove() {
        let d = Fake::default();
        let (s, v) = call(
            &d,
            "/VolumeDriver.Create",
            r#"{"Name":"v1","Opts":{"store":"eu","checkpoint":"c1"}}"#,
        )
        .await;
        assert_eq!((s, v), (200, json!({"Err": ""})));
        let (_, v) = call(&d, "/VolumeDriver.Create", r#"{"Name":"v2","Opts":null}"#).await;
        assert_eq!(v, json!({"Err": ""}));
        assert_eq!(
            call(&d, "/VolumeDriver.Path", r#"{"Name":"v1"}"#).await,
            (200, json!({"Mountpoint": "", "Err": ""}))
        );
        assert_eq!(
            call(&d, "/VolumeDriver.Mount", r#"{"Name":"v1","ID":"abc"}"#).await,
            (200, json!({"Mountpoint": "/m/v1", "Err": ""}))
        );
        assert_eq!(
            call(&d, "/VolumeDriver.Get", r#"{"Name":"v1"}"#).await,
            (
                200,
                json!({"Volume": {"Name": "v1", "Mountpoint": "/m/v1", "Status": {"store": "eu"}}, "Err": ""})
            )
        );
        let (_, v) = call(&d, "/VolumeDriver.List", "{}").await;
        assert_eq!(
            v["Volumes"],
            json!([{"Name": "v1", "Mountpoint": "/m/v1", "Status": {}}, {"Name": "v2", "Mountpoint": "", "Status": {}}])
        );
        call(&d, "/VolumeDriver.Unmount", r#"{"Name":"v1","ID":"abc"}"#).await;
        call(&d, "/VolumeDriver.Remove", r#"{"Name":"v1"}"#).await;
        assert_eq!(
            *d.calls.lock().unwrap(),
            [
                r#"create v1 {"checkpoint": "c1", "store": "eu"}"#,
                "create v2 {}",
                "mount v1 abc",
                "unmount v1 abc",
                "remove v1",
            ]
        );
    }

    #[test]
    fn docker_marks_missing_checkpoints_and_keeps_the_legacy_suffix() {
        let e = anyhow::Error::new(pando_engine::Error::CheckpointMissing("base".into())).context("copy");
        let body: Value = serde_json::from_slice(&docker_err(&e).body).unwrap();
        assert_eq!(
            body["Err"],
            "[pando:checkpoint-not-found] copy: no checkpoint base"
        );
    }

    #[tokio::test]
    async fn a_failure_reaches_docker_as_err() {
        let d = Fake::default();
        assert_eq!(
            call(&d, "/VolumeDriver.Create", r#"{"Name":"bad"}"#).await,
            (500, json!({"Err": "no store named"}))
        );
        let (s, v) = call(&d, "/VolumeDriver.Get", r#"{"Name":"nope"}"#).await;
        assert_eq!((s, v["Err"].as_str()), (500, Some("no volume nope")));
        let (s, _) = call(&d, "/VolumeDriver.Mount", "not json").await;
        assert_eq!(s, 500);
        let (s, _) = call(&d, "/VolumeDriver.Snapshot", "{}").await;
        assert_eq!(s, 500);
    }

    #[tokio::test]
    async fn the_control_socket_answers_with_events() {
        let d = Fake::default();
        let (_, c) = Caller::new();
        let a = control(
            &d,
            req("/Pando.Checkpoint", r#"{"Volume":"v1","Checkpoint":"c1"}"#),
            &c,
        )
        .await;
        assert_eq!(a.status, 200);
        assert_eq!(
            String::from_utf8(a.body).unwrap(),
            "{\"checkpoint\":\"c1\",\"event\":\"checkpointed\",\"volume\":\"v1\"}\n"
        );
        let a = control(&d, req("/Pando.Checkpoints", r#"{"Store":"eu"}"#), &c).await;
        assert_eq!(String::from_utf8(a.body).unwrap().lines().count(), 2);
        let a = control(
            &d,
            req("/Pando.DeleteCheckpoint", r#"{"Store":"eu","Checkpoint":"c1"}"#),
            &c,
        )
        .await;
        assert_eq!(a.status, 500);
        let e: Value = serde_json::from_slice(&a.body).unwrap();
        assert_eq!(
            (e["event"].as_str(), e["code"].as_u64()),
            (Some("error"), Some(3))
        );
        let a = control(&d, req("/Pando.Checkpoint", r#"{"Volume":"v1"}"#), &c).await;
        assert_eq!(a.status, 500);
        let a = control(&d, req("/VolumeDriver.Remove", r#"{"Name":"v1"}"#), &c).await;
        assert_eq!(a.status, 500, "Docker's calls are not on the control socket");
        assert_eq!(d.calls.lock().unwrap().len(), 2);
    }
}
