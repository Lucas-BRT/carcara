mod model;

use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::Html,
    routing::{get, post},
};
use chrono::Utc;
use model::{
    FitRow, IngestBatch, IngestResponse, MAX_BATCH_SIZE, MIN_SAMPLES_FOR_WEIGHTS,
    ModelWeightReport, PublicReport, confidence_label, fit_nnls_weights, normalize_window,
};
use sqlx::{Row, SqlitePool, sqlite::SqliteConnectOptions};
use std::{collections::BTreeMap, env, net::SocketAddr, path::Path, str::FromStr};
use tower_http::{cors::CorsLayer, limit::RequestBodyLimitLayer, trace::TraceLayer};
use tracing::info;

const DASHBOARD_HTML: &str = include_str!("dashboard.html");
const MAX_BODY_BYTES: usize = 512 * 1024;

#[derive(Clone)]
struct AppState {
    pool: SqlitePool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "carcara=info,tower_http=info".into()),
        )
        .init();

    let db_path = env::var("CARCARA_DB").unwrap_or_else(|_| "carcara.db".to_owned());
    if let Some(parent) = Path::new(&db_path).parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }

    let opts = SqliteConnectOptions::from_str(&format!("sqlite://{db_path}"))?
        .create_if_missing(true)
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal);
    let pool = SqlitePool::connect_with(opts).await?;
    sqlx::migrate!("./migrations").run(&pool).await?;

    let bind = env::var("CARCARA_BIND").unwrap_or_else(|_| "0.0.0.0:3000".to_owned());
    let addr: SocketAddr = bind.parse()?;
    let app = build_router(AppState { pool });

    info!("carcara listening on http://{addr}");
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/", get(dashboard))
        .route("/health", get(health))
        .route("/v1/samples", post(ingest_samples))
        .route("/v1/report.json", get(get_report))
        .route("/v1/weights.json", get(get_weights))
        .layer(RequestBodyLimitLayer::new(MAX_BODY_BYTES))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn dashboard(State(state): State<AppState>) -> Html<String> {
    let initial = compute_report(&state.pool)
        .await
        .ok()
        .and_then(|r| serde_json::to_string(&r).ok())
        .unwrap_or_else(|| "null".to_owned());
    Html(DASHBOARD_HTML.replace("__INITIAL_REPORT__", &initial))
}

async fn health() -> &'static str {
    "ok"
}

async fn ingest_samples(
    State(state): State<AppState>,
    Json(batch): Json<IngestBatch>,
) -> Result<Json<IngestResponse>, (StatusCode, String)> {
    if batch.samples.len() > MAX_BATCH_SIZE {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("batch exceeds max {MAX_BATCH_SIZE} samples"),
        ));
    }

    let now = Utc::now().to_rfc3339();
    let mut accepted = 0_usize;
    let mut duplicates = 0_usize;
    let mut rejected = 0_usize;

    for sample in &batch.samples {
        if sample.validate().is_err() {
            rejected += 1;
            continue;
        }
        let hash = sample.dedup_hash();
        let res = sqlx::query(
            r#"
            INSERT OR IGNORE INTO quota_samples (
                sample_hash, received_at, toly_version, parser_revision,
                provider, model, plan_kind, window_name, bucket,
                quota_delta_pct, uncached_input, cache_read, cache_write,
                output_tokens, turns_delta, peak_context_tokens,
                cold_miss_turns, compactions_in_interval, single_model
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(&hash)
        .bind(&now)
        .bind(sample.toly_version.trim())
        .bind(sample.parser_revision)
        .bind(sample.provider.trim().to_ascii_lowercase())
        .bind(sample.model.trim())
        .bind(sample.plan_kind.trim().to_ascii_lowercase())
        .bind(normalize_window(&sample.window_name))
        .bind(sample.bucket.trim().to_ascii_lowercase())
        .bind(sample.quota_delta_pct)
        .bind(sample.uncached_input)
        .bind(sample.cache_read)
        .bind(sample.cache_write)
        .bind(sample.output_tokens)
        .bind(sample.turns_delta)
        .bind(sample.peak_context_tokens)
        .bind(sample.cold_miss_turns)
        .bind(sample.compactions_in_interval)
        .bind(i64::from(sample.single_model))
        .execute(&state.pool)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        if res.rows_affected() > 0 {
            accepted += 1;
        } else {
            duplicates += 1;
        }
    }

    Ok(Json(IngestResponse {
        accepted,
        duplicates,
        rejected,
    }))
}

async fn compute_report(pool: &SqlitePool) -> Result<PublicReport, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        SELECT provider, model, window_name, quota_delta_pct,
               uncached_input, cache_read, output_tokens, turns_delta
        FROM quota_samples
        WHERE single_model = 1
        "#,
    )
    .fetch_all(pool)
    .await?;

    let mut grouped: BTreeMap<(String, String, String), Vec<(FitRow, i64)>> = BTreeMap::new();
    let mut total_turns = 0_i64;
    for row in &rows {
        let provider: String = row.get("provider");
        let model: String = row.get("model");
        let window_name: String = row.get("window_name");
        let quota_delta_pct: i64 = row.get("quota_delta_pct");
        let uncached_input: i64 = row.get("uncached_input");
        let cache_read: i64 = row.get("cache_read");
        let output_tokens: i64 = row.get("output_tokens");
        let turns_delta: i64 = row.get("turns_delta");
        total_turns += turns_delta;

        grouped
            .entry((provider, model, window_name))
            .or_default()
            .push((
                FitRow {
                    quota_pct: quota_delta_pct as f64,
                    uncached_mtok: uncached_input as f64 / 1e6,
                    cache_read_mtok: cache_read as f64 / 1e6,
                    output_mtok: output_tokens as f64 / 1e6,
                },
                turns_delta,
            ));
    }

    let mut models = Vec::with_capacity(grouped.len());
    for ((provider, model, window_name), entries) in grouped {
        let samples = entries.len();
        let turns: i64 = entries.iter().map(|(_, t)| *t).sum();
        let quota: i64 = entries.iter().map(|(r, _)| r.quota_pct as i64).sum();
        let fit_rows: Vec<FitRow> = entries.iter().map(|(r, _)| *r).collect();
        let (w, mae) = fit_nnls_weights(&fit_rows);
        let cache_read_ratio = if w[0] > 1e-6 { w[1] / w[0] } else { 0.0 };
        let output_ratio = if w[0] > 1e-6 { w[2] / w[0] } else { 0.0 };
        models.push(ModelWeightReport {
            provider,
            model,
            window_name,
            samples,
            total_turns: turns,
            total_quota_pct: quota,
            avg_quota_per_turn: if turns > 0 {
                quota as f64 / turns as f64
            } else {
                0.0
            },
            uncached_pct_per_mtok: w[0],
            cache_read_pct_per_mtok: w[1],
            output_pct_per_mtok: w[2],
            cache_read_ratio,
            output_ratio,
            mae_pct: mae,
            confidence: confidence_label(samples),
        });
    }

    Ok(PublicReport {
        generated_at: Utc::now().to_rfc3339(),
        total_samples: rows.len(),
        total_turns,
        models,
    })
}

async fn get_report(
    State(state): State<AppState>,
) -> Result<Json<PublicReport>, (StatusCode, String)> {
    let report = compute_report(&state.pool)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok(Json(report))
}

async fn get_weights(
    State(state): State<AppState>,
) -> Result<Json<PublicReport>, (StatusCode, String)> {
    let mut report = compute_report(&state.pool)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    report
        .models
        .retain(|m| m.samples >= MIN_SAMPLES_FOR_WEIGHTS);
    Ok(Json(report))
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn ingest_deduplicates_and_reports_weights() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        let app = build_router(AppState { pool });

        let payload = serde_json::json!({
            "samples": [
                {
                    "toly_version": "0.7.0",
                    "provider": "agy",
                    "model": "gemini-4-neon-low",
                    "window_name": "5h",
                    "quota_delta_pct": 4,
                    "uncached_input": 127000,
                    "cache_read": 1880000,
                    "output_tokens": 14100,
                    "turns_delta": 33,
                    "interval_key": "2026-12-05T07:00"
                }
            ]
        });

        let req = Request::builder()
            .method("POST")
            .uri("/v1/samples")
            .header("content-type", "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // Second identical post is deduplicated
        let req2 = Request::builder()
            .method("POST")
            .uri("/v1/samples")
            .header("content-type", "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap();
        let resp2 = app.clone().oneshot(req2).await.unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);

        let report_req = Request::builder()
            .uri("/v1/report.json")
            .body(Body::empty())
            .unwrap();
        let report_resp = app.oneshot(report_req).await.unwrap();
        assert_eq!(report_resp.status(), StatusCode::OK);
    }
}
