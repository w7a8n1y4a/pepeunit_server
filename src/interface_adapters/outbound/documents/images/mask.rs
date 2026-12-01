use super::{Rgb, SIDE};

pub(super) type Pixel = (i32, i32);

pub(super) struct Mask(Vec<bool>);

struct Edge {
    origin: Pixel,
    first_row: i32,
    last_row: i32,
    slope: f32,
}

impl Edge {
    fn new(origin: Pixel, end: Pixel) -> Self {
        Self {
            origin,
            first_row: origin.1.min(end.1),
            last_row: origin.1.max(end.1),
            slope: (end.0 - origin.0) as f32 / (end.1 - origin.1) as f32,
        }
    }

    fn crosses(&self, row: i32) -> bool {
        (self.first_row..=self.last_row).contains(&row)
    }

    fn endpoint(&self, row: i32) -> bool {
        row == self.first_row || row == self.last_row
    }

    fn intersection(&self, row: i32) -> f32 {
        (row - self.origin.1) as f32 * self.slope + self.origin.0 as f32
    }

    fn join_corner(&self, row: i32, earlier: &[Edge], crossing: f32) -> f32 {
        if self.slope == 0.0 || !self.endpoint(row) {
            return crossing;
        }
        let next = if row == self.last_row {
            row - 1
        } else {
            row + 1
        };
        let neighbor = earlier.iter().find(|edge| {
            edge.slope != 0.0
                && edge.endpoint(row)
                && edge.crosses(next)
                && edge.intersection(row).round() == crossing.round()
        });
        let Some(neighbor) = neighbor else {
            return crossing;
        };
        let left = self.intersection(next);
        let right = neighbor.intersection(next);
        if crossing > left + 1.0 && crossing > right + 1.0 {
            left.max(right).round() + 1.0
        } else if crossing < left - 1.0 && crossing < right - 1.0 {
            left.min(right).round() - 1.0
        } else {
            crossing
        }
    }
}

impl Mask {
    pub fn new() -> Self {
        Self(vec![false; SIDE * SIDE])
    }

    pub fn fill(&mut self, path: &[Pixel]) {
        self.polygon(path, true);
    }

    pub fn band(&mut self, outer: &[Pixel], inner: &[Pixel]) {
        let mut ring = Self::new();
        ring.polygon(outer, true);
        ring.polygon(inner, false);
        for (pixel, paint) in self.0.iter_mut().zip(ring.0) {
            *pixel |= paint;
        }
    }

    pub fn paint(self, pixels: &mut [Rgb], color: Rgb) {
        for (pixel, paint) in pixels.iter_mut().zip(self.0) {
            if paint {
                *pixel = color;
            }
        }
    }

    fn polygon(&mut self, path: &[Pixel], value: bool) {
        if path.len() < 3 {
            return;
        }
        let mut edges = Vec::with_capacity(path.len());
        let mut first = SIDE as i32 - 1;
        let mut last = 0;
        for (start, end) in path
            .iter()
            .copied()
            .zip(path.iter().copied().cycle().skip(1))
        {
            first = first.min(start.1);
            last = last.max(start.1);
            if start.1 == end.1 {
                self.span(start.1, start.0.min(end.0), start.0.max(end.0), value);
            } else {
                edges.push(Edge::new(start, end));
            }
        }
        let last = last.min(SIDE as i32);
        let mut intersections = Vec::with_capacity(edges.len() * 2);
        for row in first.max(0)..=last {
            intersections.clear();
            for (index, edge) in edges
                .iter()
                .enumerate()
                .filter(|(_, edge)| edge.crosses(row))
            {
                let x = edge.intersection(row);
                if row == edge.last_row && row < last {
                    intersections.extend([x, x]);
                } else {
                    intersections.push(edge.join_corner(row, &edges[..index], x));
                }
            }
            intersections.sort_unstable_by(f32::total_cmp);
            for pair in intersections.as_chunks::<2>().0 {
                let start = (pair[0].abs() + 0.5).floor().copysign(pair[0]) as i32;
                let end = (pair[1].abs() - 0.5).ceil().copysign(pair[1]) as i32;
                self.span(row, start, end, value);
            }
        }
    }

    fn span(&mut self, row: i32, start: i32, end: i32, value: bool) {
        let start = start.max(0);
        let end = end.min(SIDE as i32 - 1);
        if start <= end && (0..SIDE as i32).contains(&row) {
            let line = row as usize * SIDE;
            self.0[line + start as usize..=line + end as usize].fill(value);
        }
    }
}
