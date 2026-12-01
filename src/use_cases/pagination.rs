use num_bigint::BigInt;
use num_traits::ToPrimitive;

use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::Fault;

#[derive(Default)]
pub struct PageRequest {
    pub offset: Option<BigInt>,
    pub limit: Option<BigInt>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SortOrder {
    Ascending,
    Descending,
}

pub struct Page {
    pub offset: i64,
    pub limit: i32,
}

pub struct Paged<T> {
    pub total_count: i64,
    pub items: Vec<T>,
}

impl PageRequest {
    pub fn validate(self, maximum: i32) -> Result<Page, Fault> {
        let offset = self.offset.unwrap_or_default();
        if offset.sign() == num_bigint::Sign::Minus {
            return Err(Fault::invalid(
                ErrorCode::PaginationOffset,
                "offset must be >= 0",
            ));
        }
        let limit = self.limit.unwrap_or_else(|| maximum.into());
        if limit.sign() == num_bigint::Sign::Minus {
            return Err(Fault::invalid(
                ErrorCode::PaginationLimitNegative,
                "limit must be >= 0",
            ));
        }
        let limit = limit
            .to_i32()
            .filter(|limit| *limit <= maximum)
            .ok_or_else(|| {
                Fault::invalid(
                    ErrorCode::PaginationLimitTooLarge,
                    format!("limit must be <= {maximum}"),
                )
            })?;
        Ok(Page {
            offset: offset.to_i64().unwrap_or(i64::MAX),
            limit,
        })
    }
}

impl Page {
    pub fn slice<T: Clone>(&self, items: &[T]) -> Paged<T> {
        let offset = usize::try_from(self.offset).unwrap_or(usize::MAX);
        Paged {
            total_count: items.len() as i64,
            items: items
                .iter()
                .skip(offset)
                .take(self.limit as usize)
                .cloned()
                .collect(),
        }
    }
}
