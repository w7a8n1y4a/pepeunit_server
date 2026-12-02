use anyhow::Result;
use crc32fast::Hasher;

use super::{PNG_SIGNATURE, Rgb, SIDE};
use crate::interface_adapters::outbound::documents::deflate::Deflater;

const PIXEL_BYTES: usize = 3;
const ROW_BYTES: usize = SIDE * PIXEL_BYTES;
const DATA_CHUNK_SIZE: usize = 64 * 1024;
const LEVEL: i32 = 5;
const WINDOW_BITS: i32 = 15;
const MEMORY_LEVEL: i32 = 9;

#[derive(Clone, Copy)]
#[repr(u8)]
enum Predictor {
    Raw = 0,
    Up = 2,
    Left = 1,
    Paeth = 4,
}

pub(super) fn encode(pixels: Vec<Rgb>) -> Result<Vec<u8>> {
    let filtered = scanlines(pixels.into_flattened());
    let compressed = Deflater::new(LEVEL, WINDOW_BITS, MEMORY_LEVEL, libz_sys::Z_FILTERED)?
        .compress(&filtered)?;
    let mut png = Vec::with_capacity(PNG_SIGNATURE.len() + compressed.len() + 80);
    png.extend_from_slice(PNG_SIGNATURE);
    let dimensions = (SIDE as u32).to_be_bytes();
    let mut header = [0; 13];
    header[..4].copy_from_slice(&dimensions);
    header[4..8].copy_from_slice(&dimensions);
    header[8..10].copy_from_slice(&[8, 2]);
    chunk(&mut png, b"IHDR", &header);
    for part in compressed.chunks(DATA_CHUNK_SIZE) {
        chunk(&mut png, b"IDAT", part);
    }
    chunk(&mut png, b"IEND", &[]);
    Ok(png)
}

fn scanlines(rgb: Vec<u8>) -> Vec<u8> {
    let mut output = Vec::with_capacity(SIDE * (ROW_BYTES + 1));
    let mut previous = &[0; ROW_BYTES][..];
    let mut candidate = [0; ROW_BYTES];
    for row in rgb.as_chunks::<ROW_BYTES>().0 {
        let start = output.len();
        output.push(Predictor::Raw as u8);
        output.extend_from_slice(row);
        let mut minimum = score(row);
        for predictor in [Predictor::Up, Predictor::Left, Predictor::Paeth] {
            if minimum == 0 {
                break;
            }
            for (index, value) in row.iter().enumerate() {
                let left = index.checked_sub(PIXEL_BYTES);
                let left_color = left.map_or(0, |index| row[index]);
                let above = previous[index];
                let prediction = match predictor {
                    Predictor::Raw => 0,
                    Predictor::Up => above,
                    Predictor::Left => left_color,
                    Predictor::Paeth => {
                        paeth(left_color, above, left.map_or(0, |index| previous[index]))
                    }
                };
                candidate[index] = value.wrapping_sub(prediction);
            }
            let score = score(&candidate);
            if score < minimum {
                minimum = score;
                output[start] = predictor as u8;
                output[start + 1..].copy_from_slice(&candidate);
            }
        }
        previous = row;
    }
    output
}

fn score(row: &[u8]) -> u32 {
    row.iter()
        .map(|byte| u32::from((*byte as i8).unsigned_abs()))
        .sum()
}

fn paeth(left: u8, above: u8, diagonal: u8) -> u8 {
    let left_distance = above.abs_diff(diagonal);
    let above_distance = left.abs_diff(diagonal);
    let diagonal_distance =
        (i16::from(left) + i16::from(above) - 2 * i16::from(diagonal)).unsigned_abs();
    if left_distance <= above_distance && u16::from(left_distance) <= diagonal_distance {
        left
    } else if u16::from(above_distance) <= diagonal_distance {
        above
    } else {
        diagonal
    }
}

fn chunk(output: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
    output.extend_from_slice(&(data.len() as u32).to_be_bytes());
    output.extend_from_slice(kind);
    output.extend_from_slice(data);
    let mut crc = Hasher::new();
    crc.update(kind);
    crc.update(data);
    output.extend_from_slice(&crc.finalize().to_be_bytes());
}
