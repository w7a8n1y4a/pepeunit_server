use sha2::{Digest, Sha256};

use super::{Rgb, SIDE};

const PALETTE: [Rgb; 16] = [
    [244, 67, 54],
    [233, 30, 99],
    [156, 39, 176],
    [103, 58, 183],
    [63, 81, 181],
    [33, 150, 243],
    [3, 169, 244],
    [0, 188, 212],
    [0, 150, 136],
    [76, 175, 80],
    [139, 195, 74],
    [205, 220, 57],
    [255, 235, 59],
    [255, 193, 7],
    [255, 152, 0],
    [255, 87, 34],
];

pub(super) struct Ink(u64);

struct Noise([usize; 512]);

struct Octave {
    color: Rgb,
    frequency: f64,
    origin_x: f64,
    origin_y: f64,
    low: f64,
    high: f64,
    gain: f64,
}

pub(super) struct Field {
    pub colors: [Rgb; 4],
    noise: Noise,
    octaves: [Octave; 3],
}

impl Ink {
    pub fn new(seed: &str) -> Self {
        let state = Sha256::digest(seed.as_bytes())
            .into_iter()
            .fold(0_u64, |state, byte| {
                state.wrapping_mul(131).wrapping_add(u64::from(byte))
            });
        Self(if state == 0 { 1 } else { state })
    }

    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }

    pub fn byte(&mut self) -> u8 {
        (self.next() >> 33) as u8
    }

    pub fn below(&mut self, limit: usize) -> usize {
        if limit <= 1 {
            0
        } else {
            ((self.next() >> 17) % limit as u64) as usize
        }
    }

    pub fn span(&mut self, low: i32, high: i32) -> i32 {
        low + self.below((high - low + 1) as usize) as i32
    }

    pub fn variation(&mut self, low: i32, high: i32) -> f64 {
        f64::from(self.span(low, high)) / 100.0
    }

    pub fn bit(&mut self) -> bool {
        self.byte() & 1 != 0
    }
}

impl Noise {
    const GRADIENTS: [(f64, f64); 8] = [
        (1.0, 1.0),
        (-1.0, 1.0),
        (1.0, -1.0),
        (-1.0, -1.0),
        (1.0, 0.0),
        (-1.0, 0.0),
        (0.0, 1.0),
        (0.0, -1.0),
    ];

    fn new(ink: &mut Ink) -> Self {
        let mut permutation = std::array::from_fn::<_, 256, _>(|index| index);
        for index in (1..permutation.len()).rev() {
            permutation.swap(index, ink.below(index + 1));
        }
        Self(std::array::from_fn(|index| {
            permutation[index % permutation.len()]
        }))
    }

    fn sample(&self, x: f64, y: f64) -> f64 {
        let (x0, y0) = (x.floor(), y.floor());
        let (dx, dy) = (x - x0, y - y0);
        let (column, row) = (x0 as i32 as usize & 255, y0 as i32 as usize & 255);
        let (u, v) = (Self::fade(dx), Self::fade(dy));
        let left = self.0[column] + row;
        let right = self.0[column + 1] + row;
        let top = Self::interpolate(
            Self::gradient(self.0[left], dx, dy),
            Self::gradient(self.0[right], dx - 1.0, dy),
            u,
        );
        let bottom = Self::interpolate(
            Self::gradient(self.0[left + 1], dx, dy - 1.0),
            Self::gradient(self.0[right + 1], dx - 1.0, dy - 1.0),
            u,
        );
        Self::interpolate(top, bottom, v)
    }

    fn fade(value: f64) -> f64 {
        value * value * value * (value * (value * 6.0 - 15.0) + 10.0)
    }

    fn interpolate(a: f64, b: f64, step: f64) -> f64 {
        a + step * (b - a)
    }

    fn gradient(hash: usize, x: f64, y: f64) -> f64 {
        let (gx, gy) = Self::GRADIENTS[hash & 7];
        gx * x + gy * y
    }
}

impl Octave {
    fn new(ink: &mut Ink, color: Rgb, frequency: f64, low: f64, high: f64, gain: f64) -> Self {
        let shift = ink.variation(-5, 5);
        Self {
            color,
            frequency,
            origin_x: f64::from(ink.span(0, 5000)) / 10.0,
            origin_y: f64::from(ink.span(0, 5000)) / 10.0,
            low: low + shift,
            high: high + shift,
            gain,
        }
    }

    fn weight(&self, noise: &Noise, x: f64, y: f64) -> f64 {
        let value = noise.sample(
            x * self.frequency + self.origin_x,
            y * self.frequency + self.origin_y,
        );
        let normalized = ((value + 0.65) / 1.3).clamp(0.0, 1.0);
        let ratio = ((normalized - self.low) / (self.high - self.low)).clamp(0.0, 1.0);
        ratio * ratio * (3.0 - 2.0 * ratio) * self.gain
    }
}

impl Field {
    pub fn new(ink: &mut Ink) -> Self {
        let noise = Noise::new(ink);
        let start = ink.below(PALETTE.len());
        let step = if ink.bit() { 1 } else { 2 };
        let colors = std::array::from_fn(|index| PALETTE[(start + index * step) % PALETTE.len()]);
        let coarse = f64::from(ink.span(11, 20)) / 1000.0;
        let middle = coarse * f64::from(ink.span(24, 38)) / 10.0;
        let fine = coarse * f64::from(ink.span(52, 84)) / 10.0;
        let coarse = Octave::new(ink, colors[1], coarse, 0.22, 0.58, 1.0);
        let middle = Octave::new(ink, colors[2], middle, 0.46, 0.70, 1.0);
        let gain = ink.variation(40, 64);
        let fine = Octave::new(ink, colors[3], fine, 0.58, 0.78, gain);
        Self {
            colors,
            noise,
            octaves: [coarse, middle, fine],
        }
    }

    pub fn render(&self) -> Vec<Rgb> {
        const CELLS: usize = SIDE / 2 + 1;
        let mut lattice = Vec::with_capacity(CELLS * CELLS);
        for y in 0..CELLS {
            for x in 0..CELLS {
                lattice.push(self.mixed_color((x * 2) as f64, (y * 2) as f64));
            }
        }
        let mut pixels = vec![[0; 3]; SIDE * SIDE];
        for y in 0..CELLS - 1 {
            for x in 0..CELLS - 1 {
                let corner = y * CELLS + x;
                let top_left = lattice[corner];
                let top_right = lattice[corner + 1];
                let middle_left = average(top_left, lattice[corner + CELLS]);
                let middle_right = average(top_right, lattice[corner + CELLS + 1]);
                let pixel = y * 2 * SIDE + x * 2;
                pixels[pixel] = top_left;
                pixels[pixel + 1] = average(top_left, top_right);
                pixels[pixel + SIDE] = middle_left;
                pixels[pixel + SIDE + 1] = average(middle_left, middle_right);
            }
        }
        pixels
    }

    fn mixed_color(&self, x: f64, y: f64) -> Rgb {
        let mut color = self.colors[0].map(f64::from);
        for octave in &self.octaves {
            let weight = octave.weight(&self.noise, x, y);
            for (channel, tint) in color.iter_mut().zip(octave.color) {
                *channel += (f64::from(tint) - *channel) * weight;
            }
        }
        color.map(|channel| (channel + 0.5).floor().clamp(0.0, 255.0) as u8)
    }
}

pub(super) fn greatest_contrast(colors: &[Rgb]) -> Rgb {
    let luminance =
        |color: Rgb| (3 * u16::from(color[0]) + 6 * u16::from(color[1]) + u16::from(color[2])) / 10;
    let mut best = (PALETTE[0], 0);
    for candidate in PALETTE {
        let distance = colors
            .iter()
            .map(|color| {
                candidate
                    .into_iter()
                    .zip(*color)
                    .map(|(left, right)| u16::from(left.abs_diff(right)))
                    .sum::<u16>()
                    + luminance(candidate).abs_diff(luminance(*color))
            })
            .min()
            .unwrap_or_default();
        if distance > best.1 {
            best = (candidate, distance);
        }
    }
    best.0
}

fn average(left: Rgb, right: Rgb) -> Rgb {
    std::array::from_fn(|index| u8::midpoint(left[index], right[index]))
}
