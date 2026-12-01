use std::fmt::Write;

pub struct MonospaceTable;

impl MonospaceTable {
    pub fn render<const N: usize>(
        rows: &[[String; N]],
        title: &str,
        maximums: [Option<usize>; N],
    ) -> String {
        if rows.is_empty() || N == 0 {
            return String::new();
        }
        let mut widths = [0; N];
        let rows = rows
            .iter()
            .map(|row| {
                std::array::from_fn::<_, N, _>(|index| {
                    let lines = Self::wrap(&row[index], maximums[index]);
                    let width = lines
                        .iter()
                        .map(|line| line.chars().count())
                        .max()
                        .unwrap_or(0);
                    widths[index] = widths[index].max(width);
                    lines
                })
            })
            .collect::<Vec<_>>();
        let border = format!(
            "+{}+\n",
            widths.map(|width| "-".repeat(width + 2)).join("+")
        );
        let mut result = border.clone();
        if !title.is_empty() {
            let width = widths.iter().sum::<usize>() + 3 * N - 1;
            let padding = width.saturating_sub(title.chars().count());
            let left = padding / 2 + (padding & width & 1);
            writeln!(
                result,
                "|{}{title}{}|",
                " ".repeat(left),
                " ".repeat(padding - left)
            )
            .expect("Write to string");
            result.push_str(&border);
        }
        for row in rows {
            let height = row.iter().map(Vec::len).max().unwrap_or(0);
            for line_index in 0..height {
                result.push('|');
                for (cell, width) in row.iter().zip(widths) {
                    let line = cell.get(line_index).map_or("", String::as_str);
                    let padding = width - line.chars().count();
                    write!(result, " {line}{} |", " ".repeat(padding)).expect("Write to string");
                }
                result.push('\n');
            }
            result.push_str(&border);
        }
        result
    }

    fn wrap(text: &str, max: Option<usize>) -> Vec<String> {
        let Some(max) = max.filter(|max| *max != 0 && text.chars().count() > *max) else {
            return vec![text.to_owned()];
        };
        let mut lines = Vec::new();
        let mut current = Vec::new();
        let mut width = 0;
        for word in text.split(' ') {
            let word_length = word.chars().count();
            if width + word_length <= max {
                current.push(word);
                width += word_length + 1;
                continue;
            }
            if !current.is_empty() {
                lines.push(current.join(" "));
                current.clear();
            }
            if word_length > max {
                let letters: Vec<_> = word.chars().collect();
                lines.extend(letters.chunks(max).map(|line| line.iter().collect()));
                width = 0;
            } else {
                current.push(word);
                width = word_length + 1;
            }
        }
        if !current.is_empty() {
            lines.push(current.join(" "));
        }
        lines
    }
}
