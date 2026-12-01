use std::sync::LazyLock;

use regex::Regex;

pub struct IntegrationTestsStats {
    collected: i64,
    counts: [i64; Self::ALL.len()],
    duration: Option<f64>,
}

impl IntegrationTestsStats {
    const ALL: [&str; 9] = [
        "passed",
        "skipped",
        "failed",
        "error",
        "xfailed",
        "xpassed",
        "deselected",
        "warning",
        "not run",
    ];
    const ALWAYS_SHOWN: usize = 4;
    const TAIL_LENGTH: usize = 256;

    pub fn parse(result: &str) -> Option<Self> {
        static OUTCOMES: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(\d+)\s+(not run|[a-z]+)").expect("Valid test outcomes pattern")
        });
        static COLLECTED: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"collected\s+(\d+)\s+items?").expect("Valid test collection pattern")
        });
        static DURATION: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(r"\bin\s+([\d.]+)s").expect("Valid test duration pattern"));

        let summary = result
            .lines()
            .rev()
            .map(str::trim)
            .find(|line| line.starts_with('=') && line.contains(" in "))?;
        let mut counts = [0; Self::ALL.len()];
        for event in OUTCOMES.captures_iter(summary) {
            let name = match event.get(2)?.as_str() {
                "errors" => "error",
                "warnings" => "warning",
                name => name,
            };
            if let Some(index) = Self::ALL.iter().position(|outcome| *outcome == name) {
                counts[index] += event.get(1)?.as_str().parse::<i64>().ok()?;
            }
        }
        let collected = COLLECTED
            .captures(result)
            .and_then(|capture| capture[1].parse::<i64>().ok())
            .unwrap_or_default();
        let duration = DURATION
            .captures(summary)
            .and_then(|capture| capture[1].parse::<f64>().ok());
        Some(Self {
            collected,
            counts,
            duration,
        })
    }

    pub fn success_percentage(&self) -> Option<f64> {
        let executed = self.total() - self.count("skipped") - self.count("not run");
        if executed <= 0 {
            return None;
        }
        let success = self.count("passed") + self.count("xpassed");
        Some((success as f64 / executed as f64 * 10_000.0).round_ties_even() / 100.0)
    }

    pub fn short_summary(&self) -> Option<String> {
        let total = self.total();
        if total == 0 && self.duration.is_none() {
            return None;
        }
        let mut fields = vec![format!("total {total}")];
        fields.extend(
            Self::ALL
                .into_iter()
                .zip(self.counts)
                .enumerate()
                .filter(|(index, (_, count))| *index < Self::ALWAYS_SHOWN || *count != 0)
                .map(|(_, (name, count))| format!("{name} {count}")),
        );
        let mut text = fields.join(", ");
        if let Some(duration) = self.duration {
            use std::fmt::Write;
            write!(&mut text, " in {duration:.2}s").expect("Write to string");
        }
        Some(text)
    }

    pub fn result_line(result: &str) -> String {
        Self::parse(result)
            .and_then(|stats| stats.short_summary())
            .unwrap_or_else(|| {
                let start = result
                    .char_indices()
                    .rev()
                    .nth(Self::TAIL_LENGTH - 1)
                    .map_or(0, |(index, _)| index);
                result[start..].to_owned()
            })
    }

    fn total(&self) -> i64 {
        if self.collected > 0 {
            return self.collected - self.count("deselected");
        }
        self.counts
            .iter()
            .zip(Self::ALL)
            .filter(|(_, name)| !matches!(*name, "warning" | "deselected"))
            .map(|(count, _)| count)
            .sum()
    }

    fn count(&self, name: &str) -> i64 {
        Self::ALL
            .iter()
            .position(|field| *field == name)
            .map_or(0, |index| self.counts[index])
    }
}
