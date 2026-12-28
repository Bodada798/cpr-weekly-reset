use gateway_plugin_sdk::{
    ErrorCode, PluginFault,
    call::{
        host::{KeyListRequest, STATE_GET, STATE_PUT},
        key_budgets::*,
        management::*,
    },
    client::{
        Empty, HostClient, PluginBuilder, PluginSession, SessionConfig, TypedCall, TypedReply,
        methods,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;
type R<T> = Result<T, PluginFault>;
type Lock = Arc<Mutex<()>>;
const WEEK: i64 = 604_800_000_000;
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}
fn fault() -> PluginFault {
    PluginFault::new(ErrorCode::Fault, "weekly batch unavailable")
}
#[derive(Serialize, Deserialize)]
struct Entry {
    id: String,
    rev: u64,
}
#[derive(Serialize, Deserialize, Default)]
struct Batch {
    start: i64,
    total: usize,
    done: usize,
    skipped: usize,
    entries: Vec<Entry>,
}
impl Batch {
    fn pending(&self) -> bool {
        self.done + self.skipped < self.total
    }
    fn view(&self, version: u64, count: usize) -> Value {
        json!({"generation":version,"count":count,"start":self.start/1000,"end":(self.start+WEEK)/1000,"total":self.total,"done":self.done,"skipped":self.skipped,"pending":self.pending(),"cooldown":(self.start+60_000_000-now()).max(0)/1000})
    }
}
async fn load(h: &HostClient) -> R<(Batch, u64)> {
    let v = h
        .call(
            STATE_GET,
            json!({"namespace":"reset","key":"batch"}),
            vec![],
        )
        .await
        .map_err(|_| fault())?
        .result;
    let r = v.get("record").ok_or_else(fault)?;
    if r.is_null() {
        return Ok((Batch::default(), 0));
    }
    Ok((
        serde_json::from_value(r["value"].clone()).map_err(|_| fault())?,
        r["version"].as_u64().ok_or_else(fault)?,
    ))
}
async fn save(h: &HostClient, b: &Batch, v: u64) -> R<u64> {
    let reply=h.call(STATE_PUT,json!({"namespace":"reset","key":"batch","value":b,"expected_version":(v!=0).then_some(v)}),vec![]).await.map_err(|_|fault())?;
    reply.result["version"].as_u64().ok_or_else(fault)
}
async fn ids(h: &HostClient) -> R<Vec<String>> {
    let mut cursor = None;
    let mut out = vec![];
    loop {
        let page = h.list_keys(KeyListRequest { cursor, limit: 50 }).await?;
        out.extend(page.keys.into_iter().map(|k| k.id));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}
async fn read(h: &HostClient, id: &str) -> R<KeyBudgetWindow> {
    h.get_key_budget_window(GetKeyBudgetWindowRequest {
        client_key_id: id.into(),
        period: WindowPeriod::Weekly,
    })
    .await
}
async fn write(h: &HostClient, id: &str, rev: u64, w: Option<ExplicitBudgetWindow>) -> R<u64> {
    Ok(h.set_key_budget_window(SetKeyBudgetWindowRequest {
        client_key_id: id.into(),
        period: WindowPeriod::Weekly,
        expected_revision: rev,
        window: w,
    })
    .await?
    .revision)
}
// Never clear the budget directly: a native reset starts the clock only on next use.
// Recover either half of the two-step operation without discarding post-click charges.
async fn apply(h: &HostClient, e: &Entry, t: i64) -> R<bool> {
    let w = read(h, &e.id).await?;
    let same = w.starts_at_us == Some(t) && w.ends_at_us == Some(t + WEEK);
    if same && !w.explicit && w.revision == e.rev + 2 {
        return Ok(true);
    }
    let rev = if same && w.explicit && w.revision == e.rev + 1 {
        w.revision
    } else if !w.explicit && w.revision == e.rev && now() - t < 3_600_000_000 {
        write(
            h,
            &e.id,
            e.rev,
            Some(ExplicitBudgetWindow {
                starts_at_us: t,
                ends_at_us: t + WEEK,
            }),
        )
        .await?
    } else {
        return Ok(false);
    };
    // Return to rolling mode immediately, preserving the exact boundaries and spend.
    write(h, &e.id, rev, None).await?;
    Ok(true)
}
async fn run(h: &HostClient, b: &mut Batch, mut version: u64) -> R<u64> {
    while b.pending() {
        let e = &b.entries[b.done + b.skipped];
        match apply(h, e, b.start).await {
            Ok(true) => b.done += 1,
            Ok(false) => b.skipped += 1,
            Err(err) if matches!(err.code, ErrorCode::Rejected | ErrorCode::Conflict) => {
                // Never forget a still-owned explicit window, even if release was interrupted.
                match read(h, &e.id).await {
                    Ok(w)
                        if w.explicit
                            && w.starts_at_us == Some(b.start)
                            && w.ends_at_us == Some(b.start + WEEK)
                            && w.revision == e.rev + 1 =>
                    {
                        return Err(err);
                    }
                    Err(x) if x.code != ErrorCode::Rejected => return Err(x),
                    _ => b.skipped += 1,
                }
            }
            Err(err) => return Err(err),
        }
        if !b.pending() {
            b.entries.clear()
        }
        if !b.pending() || (b.done + b.skipped) % 8 == 0 {
            version = save(h, b, version).await?
        }
    }
    Ok(version)
}
fn reply(status: u16, body: Value) -> R<TypedReply<ManagementResponse>> {
    Ok(TypedReply::new(ManagementResponse {
        status,
        content_type: "application/json".into(),
        headers: vec![],
    })
    .with_payload(serde_json::to_vec(&body).map_err(|_| fault())?))
}
async fn handle(c: TypedCall<ManagementRequest>, lock: Lock) -> R<TypedReply<ManagementResponse>> {
    let h = &c.host;
    if c.request.method == "GET" && c.request.path == "summary" {
        let (b, v) = load(h).await?;
        return reply(200, b.view(v, ids(h).await?.len()));
    }
    let input = serde_json::from_slice::<Value>(&c.payload).unwrap_or_default();
    if c.request.method != "POST" || c.request.path != "reset" || input["action"] != "reset-weekly"
    {
        return reply(400, json!({"error":"invalid"}));
    }
    let Ok(_guard) = lock.try_lock() else {
        return reply(409, json!({"error":"busy"}));
    };
    let t = now();
    let (old, v) = load(h).await?;
    if !can_start(&old, v, &input, t) {
        return reply(409, json!({"error":"stale"}));
    }
    let keys = ids(h).await?;
    if keys.is_empty() || input["count"] != keys.len() {
        return reply(409, json!({"error":"changed"}));
    }
    let mut b = Batch {
        start: t,
        total: keys.len(),
        ..Default::default()
    };
    for id in keys {
        let w = read(h, &id).await?;
        if w.explicit {
            return reply(409, json!({"error":"managed"}));
        }
        b.entries.push(Entry {
            id,
            rev: w.revision,
        })
    }
    let v = save(h, &b, v).await?;
    let v = run(h, &mut b, v).await?;
    reply(200, b.view(v, b.total))
}
fn registration() -> ManagementRegistration {
    ManagementRegistration {
        routes: [("GET", "summary"), ("POST", "reset")]
            .into_iter()
            .map(|(method, path)| ManagementRoute {
                method: method.into(),
                path: path.into(),
                request_content_types: if method == "POST" {
                    vec!["application/json".into()]
                } else {
                    vec![]
                },
                response_content_types: vec!["application/json".into()],
            })
            .collect(),
        resources: ["web/index.html", "web/app.js", "web/app.css"]
            .into_iter()
            .map(|path| ManagementResource {
                path: path.into(),
                public: false,
            })
            .collect(),
        pages: vec![ManagementPage {
            id: "weekly-reset".into(),
            title: "全员周额度重置".into(),
            description: Some("统一周起点，保留累计用量".into()),
            entry: "web/index.html".into(),
            icon: None,
        }],
        callbacks: vec![],
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = PluginSession::accept(
        tokio::io::stdin(),
        tokio::io::stdout(),
        SessionConfig::default(),
    )
    .await?;
    let lock = Lock::default();
    let gate = lock.clone();
    let plugin = PluginBuilder::from_json(include_bytes!("../../plugin.json"))?
        .management(registration(), move |c| handle(c, gate.clone()))?
        .on(methods::RECONCILE, move |c: TypedCall<Empty>| {
            let lock = lock.clone();
            async move {
                if let Ok(_guard) = lock.try_lock() {
                    let (mut b, v) = load(&c.host).await?;
                    if b.pending() {
                        run(&c.host, &mut b, v).await?;
                    }
                }
                Ok(TypedReply::new(Empty {}))
            }
        })?
        .build()?;
    session.run(plugin).await?;
    Ok(())
}

fn can_start(batch: &Batch, version: u64, body: &Value, at: i64) -> bool {
    !batch.pending() && body["generation"] == version && at - batch.start >= 60_000_000
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn stale_or_concurrent_action_is_rejected() {
        let mut b = Batch {
            start: 10,
            total: 1,
            ..Default::default()
        };
        let input = json!({"generation":2});
        assert!(!can_start(&b, 2, &input, 70_000_000));
        b.done = 1;
        assert!(!can_start(&b, 3, &input, 70_000_000));
        assert!(!can_start(&b, 2, &input, 60_000_009));
        assert!(can_start(&b, 2, &input, 60_000_010));
    }
    #[test]
    fn summary_is_anonymous() {
        let mut b = Batch {
            start: 1_000_000,
            total: 1,
            ..Default::default()
        };
        b.entries.push(Entry {
            id: "private-id".into(),
            rev: 1,
        });
        let s = b.view(1, 1);
        assert_eq!(s["end"], 604801000);
        assert!(!s.to_string().contains("private-id"));
    }
}

#[test]
fn validates_public_manifest() {
    assert_eq!(gateway_plugin_sdk::PROTOCOL_VERSION, 9);
    PluginBuilder::from_json(include_bytes!("../../plugin.json")).unwrap();
}
