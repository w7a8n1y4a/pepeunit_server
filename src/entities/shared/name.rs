pub struct NamePolicy;

impl NamePolicy {
    const MIN_LENGTH: usize = 4;
    const MAX_LENGTH: usize = 20;

    pub fn allows(value: &str) -> bool {
        (Self::MIN_LENGTH..=Self::MAX_LENGTH).contains(&value.len())
            && value.bytes().all(|character| {
                character.is_ascii_alphanumeric() || matches!(character, b'_' | b'-' | b'.')
            })
    }
}
