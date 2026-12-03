use sqlx::{Postgres, QueryBuilder};

use crate::use_cases::pagination::{Page, SortOrder};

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
