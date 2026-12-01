use std::f64::consts::{FRAC_PI_2, PI, TAU};

use super::field::{Ink, greatest_contrast};
use super::mask::{Mask, Pixel};
use super::{Rgb, SIDE};

#[derive(Clone, Copy)]
struct Point {
    x: f64,
    y: f64,
}

#[derive(Clone, Copy)]
struct Placement {
    center: Point,
    radius: f64,
    angle: f64,
}

#[derive(Clone, Copy)]
struct Axes {
    aspect: f64,
    tall: bool,
}

struct Rings {
    sides: usize,
    count: usize,
    band: f64,
    gap: f64,
    axes: Axes,
    twist: f64,
    ticks: usize,
}

struct Star {
    points: usize,
    inner: f64,
    hollow: bool,
}

struct Snowflake {
    sides: usize,
    depth: usize,
    bulge: f64,
    hollow: bool,
    axes: Axes,
}

struct Gasket {
    sides: usize,
    depth: usize,
    twist: f64,
    hollow: bool,
}

struct Radial {
    arms: usize,
    sides: usize,
    depth: usize,
    twist: f64,
    band: f64,
}

enum Shape {
    Rings(Rings),
    Star(Star),
    Snowflake(Snowflake),
    Gasket(Gasket),
    Radial(Radial),
}

pub(super) fn paint(pixels: &mut [Rgb], ink: &mut Ink, colors: [Rgb; 4]) {
    let place = Placement::new(ink);
    let outer = Shape::new(ink, place.radius);
    let primary = greatest_contrast(&colors);
    outer.draw(place).paint(pixels, primary);
    let opening = outer.opening(place.radius);
    if opening >= 18.0 {
        let inner = Shape::new(ink, opening);
        let [a, b, c, d] = colors;
        let secondary = greatest_contrast(&[a, b, c, d, primary]);
        inner
            .draw(Placement {
                radius: opening,
                angle: place.angle + radians(ink.span(0, 359)),
                ..place
            })
            .paint(pixels, secondary);
    }
}

impl Placement {
    const CENTER: f64 = SIDE as f64 / 2.0;

    fn new(ink: &mut Ink) -> Self {
        let angle = radians(ink.span(0, 359));
        let (center, radius) = match ink.byte() {
            0..150 => {
                let radius = ink.span(64, 84);
                let slack = 16.min(90 - radius);
                let center = Point {
                    x: Self::CENTER + f64::from(ink.span(-slack, slack)),
                    y: Self::CENTER + f64::from(ink.span(-slack, slack)),
                };
                (center, f64::from(radius))
            }
            150..215 => (
                Point {
                    x: Self::CENTER,
                    y: Self::CENTER,
                },
                f64::from(ink.span(92, 112)),
            ),
            _ => {
                let radius = ink.span(48, 68);
                let margin = radius + 6;
                let center = Point {
                    x: f64::from(ink.span(margin, SIDE as i32 - margin)),
                    y: f64::from(ink.span(margin, SIDE as i32 - margin)),
                };
                (center, f64::from(radius))
            }
        };
        Self {
            center,
            radius,
            angle,
        }
    }

    fn outline(self, axes: (f64, f64), sides: usize) -> impl Iterator<Item = Point> {
        let step = TAU / sides as f64;
        (0..sides).map(move |index| {
            let angle = self.angle + step * index as f64;
            Point {
                x: self.center.x + axes.0 * cos(angle),
                y: self.center.y + axes.1 * sin(angle),
            }
        })
    }

    fn polygon(self, axes: (f64, f64), sides: usize) -> Vec<Pixel> {
        self.outline(axes, sides).map(Point::pixel).collect()
    }

    fn round_polygon(self, sides: usize) -> Vec<Pixel> {
        self.polygon((self.radius, self.radius), sides)
    }

    fn bar(self, angle: f64, start: f64, end: f64, width: f64) -> [Pixel; 4] {
        let (cosine, sine) = (cos(angle), sin(angle));
        let offset_x = -sine * width / 2.0;
        let offset_y = cosine * width / 2.0;
        let beginning = Point {
            x: self.center.x + cosine * start,
            y: self.center.y + sine * start,
        };
        let tip = Point {
            x: self.center.x + cosine * end,
            y: self.center.y + sine * end,
        };
        [
            Point {
                x: beginning.x + offset_x,
                y: beginning.y + offset_y,
            }
            .pixel(),
            Point {
                x: tip.x + offset_x,
                y: tip.y + offset_y,
            }
            .pixel(),
            Point {
                x: tip.x - offset_x,
                y: tip.y - offset_y,
            }
            .pixel(),
            Point {
                x: beginning.x - offset_x,
                y: beginning.y - offset_y,
            }
            .pixel(),
        ]
    }
}

impl Point {
    fn pixel(self) -> Pixel {
        (nearest(self.x), nearest(self.y))
    }
}

impl Axes {
    fn radii(self, radius: f64) -> (f64, f64) {
        let minor = radius / self.aspect;
        if self.tall {
            (minor, radius)
        } else {
            (radius, minor)
        }
    }
}

impl Shape {
    fn new(ink: &mut Ink, radius: f64) -> Self {
        match ink.below(6) {
            0 => Self::Rings(Rings::seal(ink)),
            1 => Self::Rings(Rings::frame(ink)),
            2 => Self::Star(Star {
                points: ink.span(4, 8) as usize,
                inner: ink.variation(32, 46),
                hollow: ink.byte() < 80,
            }),
            3 => Self::Snowflake(Snowflake::new(ink, radius)),
            4 => Self::Gasket(Gasket::new(ink, radius)),
            _ => Self::Radial(Radial::new(ink, radius)),
        }
    }

    fn opening(&self, radius: f64) -> f64 {
        match self {
            Self::Rings(rings) => rings.opening(radius),
            Self::Star(star) => radius * star.inner * 0.78,
            Self::Snowflake(shape) => radius * if shape.hollow { 0.50 } else { 0.44 },
            Self::Gasket(_) => radius * 0.22,
            Self::Radial(_) => radius * 0.26,
        }
    }

    fn draw(&self, place: Placement) -> Mask {
        let mut mask = Mask::new();
        match self {
            Self::Rings(shape) => shape.draw(&mut mask, place),
            Self::Star(shape) => shape.draw(&mut mask, place),
            Self::Snowflake(shape) => shape.draw(&mut mask, place),
            Self::Gasket(shape) => shape.draw(&mut mask, place, shape.depth),
            Self::Radial(shape) => shape.draw(&mut mask, place, shape.depth, true),
        }
        mask
    }
}

impl Rings {
    fn seal(ink: &mut Ink) -> Self {
        let sides = if ink.byte() < 120 {
            ink.span(12, 18)
        } else {
            ink.span(5, 8)
        } as usize;
        let ticks = if ink.bit() {
            ink.span(5, 9) as usize * 2
        } else {
            0
        };
        let count = ink.span(2, 3) as usize;
        let band = ink.variation(15, 24);
        let gap = ink.variation(7, 13);
        let aspect = ink.variation(100, 124);
        let twist = radians(ink.span(0, 22));
        let axes = Axes {
            aspect,
            tall: ink.bit(),
        };
        Self {
            sides,
            count,
            band,
            gap,
            axes,
            twist,
            ticks,
        }
    }

    fn frame(ink: &mut Ink) -> Self {
        let sides = match ink.byte() {
            0..150 => 4,
            150..210 => 3,
            _ => ink.span(5, 6) as usize,
        };
        let twist = if ink.byte() < 110 {
            0.0
        } else {
            radians(ink.span(7, 16))
        };
        Self {
            sides,
            count: ink.span(4, 6) as usize,
            band: ink.variation(12, 18),
            gap: ink.variation(6, 11),
            axes: Axes {
                aspect: ink.variation(108, 150),
                tall: ink.bit(),
            },
            twist,
            ticks: 0,
        }
    }

    fn radii(&self, radius: f64) -> impl Iterator<Item = (f64, f64)> {
        let minimum_band = if radius > 0.0 {
            5.5 / radius
        } else {
            self.band
        };
        let band = self.band.max(minimum_band).min(0.4);
        let shrink = (1.0 - band - self.gap).max(0.5);
        std::iter::successors(Some(radius), move |ring| Some(ring * shrink))
            .take(self.count)
            .take_while(|ring| *ring >= 12.0)
            .map(move |ring| (ring, ring * (1.0 - band)))
    }

    fn opening(&self, radius: f64) -> f64 {
        self.radii(radius).last().map_or(0.0, |(_, inner)| inner) / self.axes.aspect * 0.84
    }

    fn draw(&self, mask: &mut Mask, place: Placement) {
        for (index, (outer, inner)) in self.radii(place.radius).enumerate() {
            let ring = Placement {
                angle: place.angle + self.twist * index as f64,
                ..place
            };
            mask.band(
                &ring.polygon(self.axes.radii(outer), self.sides),
                &ring.polygon(self.axes.radii(inner), self.sides),
            );
        }
        if self.ticks == 0 {
            return;
        }
        let length = 7.0_f64.max(place.radius * 0.13);
        let width = 4.0_f64.max(length * 0.42);
        let step = TAU / self.ticks as f64;
        for index in 0..self.ticks {
            let angle = place.angle + step * index as f64;
            mask.fill(&place.bar(angle, place.radius * 0.90, place.radius + length, width));
        }
    }
}

impl Star {
    fn draw(&self, mask: &mut Mask, place: Placement) {
        let outer = self.outline(place);
        if self.hollow {
            let inner = self.outline(Placement {
                radius: place.radius * 0.62,
                ..place
            });
            mask.band(&outer, &inner);
        } else {
            mask.fill(&outer);
        }
    }

    fn outline(&self, place: Placement) -> Vec<Pixel> {
        let step = PI / self.points as f64;
        (0..self.points * 2)
            .map(|index| {
                let angle = place.angle + step * index as f64;
                let radius = if index % 2 == 0 {
                    place.radius
                } else {
                    place.radius * self.inner
                };
                Point {
                    x: place.center.x + radius * cos(angle),
                    y: place.center.y + radius * sin(angle),
                }
                .pixel()
            })
            .collect()
    }
}

impl Snowflake {
    fn new(ink: &mut Ink, radius: f64) -> Self {
        let mut bulge = ink.variation(-100, 120);
        if -0.4 < bulge && bulge < 0.4 {
            bulge = if bulge >= 0.0 { 0.86 } else { -0.72 };
        }
        let depth = if radius < 40.0 {
            1
        } else if radius < 96.0 {
            2
        } else {
            ink.span(2, 3) as usize
        };
        Self {
            sides: ink.span(3, 6) as usize,
            depth,
            bulge,
            hollow: bulge > 0.0 && ink.byte() < 70,
            axes: Axes {
                aspect: ink.variation(100, 118),
                tall: ink.bit(),
            },
        }
    }

    fn draw(&self, mask: &mut Mask, place: Placement) {
        let (x, y) = self.axes.radii(place.radius);
        let outer = self.outline(place, (x, y));
        if self.hollow {
            mask.band(&outer, &self.outline(place, (x * 0.58, y * 0.58)));
        } else {
            mask.fill(&outer);
        }
    }

    fn outline(&self, place: Placement, axes: (f64, f64)) -> Vec<Pixel> {
        let points: Vec<_> = place.outline(axes, self.sides).collect();
        let mut path = Vec::new();
        for (start, end) in points
            .iter()
            .copied()
            .zip(points.iter().copied().cycle().skip(1))
        {
            self.add_edge(&mut path, start, end, self.depth);
        }
        path
    }

    fn add_edge(&self, path: &mut Vec<Pixel>, start: Point, end: Point, depth: usize) {
        if depth == 0 {
            path.push(start.pixel());
            return;
        }
        let (dx, dy) = (end.x - start.x, end.y - start.y);
        let first = Point {
            x: start.x + dx / 3.0,
            y: start.y + dy / 3.0,
        };
        let second = Point {
            x: start.x + 2.0 * dx / 3.0,
            y: start.y + 2.0 * dy / 3.0,
        };
        let peak = Point {
            x: (first.x + second.x) / 2.0 + -dy * self.bulge / 3.0,
            y: (first.y + second.y) / 2.0 + dx * self.bulge / 3.0,
        };
        for (start, end) in [(start, first), (first, peak), (peak, second), (second, end)] {
            self.add_edge(path, start, end, depth - 1);
        }
    }
}

impl Gasket {
    fn new(ink: &mut Ink, radius: f64) -> Self {
        let depth = if radius < 42.0 || !ink.bit() {
            1
        } else if radius > 90.0 && ink.bit() {
            3
        } else {
            2
        };
        Self {
            sides: ink.span(3, 5) as usize,
            depth,
            twist: radians(ink.span(0, 18)),
            hollow: ink.bit(),
        }
    }

    fn draw(&self, mask: &mut Mask, place: Placement, depth: usize) {
        if depth == 0 || place.radius < 8.0 {
            let outer = place.round_polygon(self.sides);
            if self.hollow && place.radius >= 12.0 {
                let inner = Placement {
                    radius: place.radius * 0.52,
                    ..place
                }
                .round_polygon(self.sides);
                mask.band(&outer, &inner);
            } else {
                mask.fill(&outer);
            }
            return;
        }
        let step = TAU / self.sides as f64;
        for index in 0..self.sides {
            let arm = place.angle + step * index as f64;
            self.draw(
                mask,
                Placement {
                    center: Point {
                        x: place.center.x + cos(arm) * place.radius * 0.5,
                        y: place.center.y + sin(arm) * place.radius * 0.5,
                    },
                    radius: place.radius * 0.5,
                    angle: place.angle + self.twist,
                },
                depth - 1,
            );
        }
    }
}

impl Radial {
    const REACH: f64 = 0.66;

    fn new(ink: &mut Ink, radius: f64) -> Self {
        let arms = ink.span(3, 6) as usize;
        let depth = if radius > 100.0 && arms <= 4 && ink.bit() {
            2
        } else {
            1
        };
        Self {
            arms,
            sides: ink.span(3, 6) as usize,
            depth,
            twist: radians(ink.span(-18, 18)),
            band: ink.variation(7, 12),
        }
    }

    fn draw(&self, mask: &mut Mask, place: Placement, depth: usize, root: bool) {
        let step = TAU / self.arms as f64;
        if root {
            let width = 4.0_f64.max(place.radius * self.band);
            for index in 0..self.arms {
                let angle = place.angle + step * index as f64;
                mask.fill(&place.bar(
                    angle,
                    place.radius * 0.30,
                    place.radius * Self::REACH,
                    width,
                ));
            }
        } else {
            let tip = Placement {
                radius: 6.0_f64.max(place.radius * 0.34),
                ..place
            };
            mask.fill(&tip.round_polygon(self.sides));
        }
        if depth == 0 || place.radius < 22.0 {
            return;
        }
        let distance = place.radius * Self::REACH;
        for index in 0..self.arms {
            let angle = place.angle + step * index as f64 + self.twist;
            self.draw(
                mask,
                Placement {
                    center: Point {
                        x: place.center.x + cos(angle) * distance,
                        y: place.center.y + sin(angle) * distance,
                    },
                    radius: place.radius * 0.42,
                    angle,
                },
                depth - 1,
                false,
            );
        }
    }
}

fn radians(degrees: i32) -> f64 {
    f64::from(degrees) * TAU / 360.0
}

fn nearest(value: f64) -> i32 {
    (value.abs() + 0.5).floor().copysign(value) as i32
}

fn cos(angle: f64) -> f64 {
    sin(angle + FRAC_PI_2)
}

fn sin(angle: f64) -> f64 {
    let mut x = angle - (angle / TAU + 0.5).floor() * TAU;
    if x > FRAC_PI_2 {
        x = PI - x;
    } else if x < -FRAC_PI_2 {
        x = -PI - x;
    }
    let x2 = x * x;
    x * (1.0
        + x2 * (-1.0 / 6.0
            + x2 * (1.0 / 120.0
                + x2 * (-1.0 / 5040.0
                    + x2 * (1.0 / 362880.0
                        + x2 * (-1.0 / 39916800.0 + x2 * (1.0 / 6227020800.0)))))))
}
