use anyhow::{Context, Result};
use sqlx::{Postgres, QueryBuilder, Row, postgres::PgRow};
use uuid::Uuid;

use crate::use_cases::pagination::{Page, Paged, SortOrder};

pub(super) fn search_patterns(search: &str) -> Vec<String> {
    search
        .split_whitespace()
        .map(|word| format!("%{word}%"))
        .collect()
}

pub(super) fn sort_direction(order: SortOrder) -> &'static str {
    match order {
        SortOrder::Ascending => "ASC",
        SortOrder::Descending => "DESC",
    }
}

pub(super) fn append_page(query: &mut QueryBuilder<Postgres>, page: Page) {
    query
        .push(" OFFSET ")
        .push_bind(page.offset)
        .push(" LIMIT ")
        .push_bind(page.limit);
}

pub(super) fn counted_page<T>(
    rows: Vec<PgRow>,
    decode: impl Fn(&PgRow) -> Result<T>,
) -> Result<Paged<T>> {
    let total_count = rows
        .first()
        .context("Missing page count")?
        .try_get("total_count")?;
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        if row.try_get::<Option<Uuid>, _>("uuid")?.is_some() {
            items.push(decode(&row)?);
        }
    }
    Ok(Paged { total_count, items })
}
