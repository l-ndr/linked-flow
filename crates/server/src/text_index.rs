//! One worker publishes deferred text and packs sealed posting trees.
//! Inline writes can seal a tree too, so both modes follow commits.
use super::*;

pub async fn worker(db: Arc<Engine>, mut changes: watch::Receiver<()>) {
    let mut backoff = Duration::from_millis(250);
    while changes.has_changed().is_ok() {
        // A commit after this point either appears in the scan or leaves a
        // notification for changed(). Never delay an existing backlog.
        changes.borrow_and_update();
        let engine = db.clone();
        // Recheck the indexing queue between trees. Cancellation leaves
        // at most one blocking operation in flight.
        let result =
            blocking(move || Ok(engine.index_pending()? != 0 || engine.compact_postings()?)).await;
        match result {
            Ok(progress) => {
                backoff = Duration::from_millis(250);
                if progress {
                    continue;
                }
                if changes.changed().await.is_err() {
                    return;
                }
                // Coalesce a burst of commits without polling an idle store.
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(e) => {
                log!("text index maintenance failed, retrying: {e:#}");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn start_for_test(
        db: Arc<Engine>,
        defer_text_index: bool,
    ) -> (App, std::thread::JoinHandle<()>) {
        let mode = StoreMode {
            defer_text_index,
            ..Default::default()
        };
        start(db, mode, Tokens::default(), None, watch::channel(false).1)
    }

    async fn append(app: &App, body: &str) -> Result<Uuid> {
        let session = Write::Start(serde_json::from_value(json!({"title":"test"}))?);
        let Json(created) = app.write(session).await.unwrap();
        let id = Uuid::new_v4();
        let batch = serde_json::from_value(json!({
            "expectedHead": null,
            "entities": [{"id": id, "kind":"message", "body":body}]
        }))?;
        let session = serde_json::from_value(created["id"].clone())?;
        let Json(reply) = app.write(Write::Append(session, batch)).await.unwrap();
        assert_eq!(reply["head"], json!(id));
        Ok(id)
    }

    async fn query(app: &App, uri: &str) -> Result<Value> {
        let opts = Query::try_from_uri(&uri.parse()?)?;
        let q = Search {
            q: "sapphire".into(),
            mode: Mode::Keyword,
            ..Default::default()
        };
        Ok(search(State(app.clone()), opts, Json(q)).await.unwrap().0)
    }

    #[tokio::test]
    async fn only_explicitly_lag_tolerant_queries_skip_pending_text() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = Arc::new(Engine::open(tmp.path())?);
        // Hold the background worker back to exercise both search paths
        // deterministically against the same committed batch.
        let (app, writer) = start_for_test(db, true);
        let id = append(&app, "sapphire").await?;
        let stale = query(&app, "/search?allowIndexLag=true").await?;
        assert_eq!(stale["entities"], json!([]));
        assert_eq!(stale["text_index"]["pending_batches"], 1);
        assert_eq!(app.db.text_index_status()?.pending_batches, 1);
        let strong = query(&app, "/search").await?;
        assert_eq!(strong["entities"][0]["id"], json!(id));
        assert_eq!(app.db.text_index_status()?.pending_batches, 0);
        assert!(query(&app, "/search?allowIndexLag=invalid").await.is_err());
        drop(app);
        writer.join().unwrap();
        Ok(())
    }

    async fn indexed(app: &App, packed: bool) -> Result<Value> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if (!packed || app.db.stats()?["packed_trees"].as_u64().unwrap() > 0)
                    && app.db.text_index_status()?.pending_batches == 0
                {
                    // A strong search could drain the queue itself.
                    return query(app, "/search?allowIndexLag=true").await;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?
    }

    #[tokio::test]
    async fn restart_drains_text_and_packs_after_inline_or_deferred_appends() -> Result<()> {
        // Fill one tree before the next append seals it.
        let terms = (0..5000)
            .map(|i| format!("term{i}"))
            .collect::<Vec<_>>()
            .join(" ");
        for defer in [false, true] {
            let tmp = tempfile::tempdir()?;
            let db = Arc::new(Engine::open(tmp.path())?);
            let (app, writer) = start_for_test(db, true);
            let id = append(&app, &format!("sapphire {terms}")).await?;
            drop(app);
            writer.join().unwrap();

            let db = Arc::new(Engine::open(tmp.path())?);
            assert_eq!(db.text_index_status()?.pending_batches, 1);
            let (app, writer) = start_for_test(db, defer);
            let indexing = tokio::spawn(worker(app.db.clone(), app.signals.all.subscribe()));
            assert_eq!(indexed(&app, false).await?["entities"][0]["id"], json!(id));
            let next = append(&app, "sapphire").await?;
            let page = indexed(&app, true).await?;
            let hits = page["entities"].as_array().unwrap();
            assert_eq!(hits.len(), 2);
            for expected in [id, next] {
                assert!(hits.iter().any(|hit| hit["id"] == json!(expected)));
            }
            drop(app);
            writer.join().unwrap();
            tokio::time::timeout(Duration::from_secs(5), indexing).await??;
        }
        Ok(())
    }
}
