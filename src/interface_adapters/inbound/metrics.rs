use std::fmt::Write;

#[derive(Clone)]
pub(super) struct Histogram<const N: usize> {
    buckets: [u64; N],
    pub(super) count: u64,
    total_seconds: f64,
}

impl<const N: usize> Default for Histogram<N> {
    fn default() -> Self {
        Self {
            buckets: [0; N],
            count: 0,
            total_seconds: 0.0,
        }
    }
}

impl<const N: usize> Histogram<N> {
    pub(super) fn record(&mut self, seconds: f64, bounds: &[f64; N]) {
        let index = bounds.partition_point(|bound| *bound < seconds);
        if let Some(bucket) = self.buckets.get_mut(index) {
            *bucket += 1;
        }
        self.count += 1;
        self.total_seconds += seconds;
    }

    pub(super) fn render(&self, result: &mut String, name: &str, labels: &str, bounds: &[f64; N]) {
        let mut count = 0;
        let label_prefix = if labels.is_empty() {
            String::new()
        } else {
            format!("{labels},")
        };
        for (index, bound) in bounds.iter().enumerate() {
            count += self.buckets[index];
            writeln!(
                result,
                "{name}_bucket{{{label_prefix}le=\"{bound:?}\"}} {count}"
            )
            .expect("Write to string");
        }
        writeln!(
            result,
            "{name}_bucket{{{label_prefix}le=\"+Inf\"}} {}",
            self.count
        )
        .expect("Write to string");
        let labels = if labels.is_empty() {
            String::new()
        } else {
            format!("{{{labels}}}")
        };
        writeln!(
            result,
            "{name}_count{labels} {}\n{name}_sum{labels} {}",
            self.count, self.total_seconds
        )
        .expect("Write to string");
    }
}

pub(super) fn quoted_label(value: &str) -> String {
    let mut label = String::with_capacity(value.len() + 2);
    label.push('"');
    for character in value.chars() {
        match character {
            '\\' => label.push_str("\\\\"),
            '"' => label.push_str("\\\""),
            '\n' => label.push_str("\\n"),
            _ => label.push(character),
        }
    }
    label.push('"');
    label
}
