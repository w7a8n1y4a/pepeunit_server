use std::{borrow::Cow, collections::HashMap, fmt::Write, str::Chars};

use anyhow::{Context, Result, bail, ensure};
use num_bigint::BigInt;
use regex::Regex;
use serde_json::{Map, Number, Value};
use yaml_rust2::{
    Yaml, YamlEmitter,
    parser::{Event, Parser, Tag},
    scanner::{Marker, ScanError, TScalarStyle},
};

use crate::entities::devices::payload::Payload;

pub struct YamlDocument {
    integer: Regex,
    float: Regex,
    timestamp: Regex,
    allow_timestamps: bool,
}

struct Aliases {
    anchors: HashMap<usize, Anchor>,
    remaining: usize,
}

struct Anchor {
    value: Value,
    size: usize,
    depth: usize,
}

impl YamlDocument {
    const MAX_DEPTH: usize = 128;
    const MAX_EXPANSION_BYTES: usize = 8 * 1024 * 1024;
    const TAG_URI: &str = "tag:yaml.org,2002:";

    pub fn new() -> Result<Self> {
        Ok(Self {
            integer: Regex::new(
                r"\A[-+]?(?:0b[0-1_]+|0[0-7_]+|0|[1-9][0-9_]*|0x[0-9a-fA-F_]+|[1-9][0-9_]*(?::[0-5]?[0-9])+)\z",
            )?,
            float: Regex::new(
                r"\A(?:[-+]?[0-9][0-9_]*\.[0-9_]*(?:[eE][-+][0-9]+)?|\.[0-9][0-9_]*(?:[eE][-+][0-9]+)?|[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+\.[0-9_]*|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))\z",
            )?,
            timestamp: Regex::new(
                r"\A(?:[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{4}-[0-9]{1,2}-[0-9]{1,2}(?:[Tt]|[ \t]+)[0-9]{1,2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]*)?(?:[ \t]*(?:Z|[-+][0-9]{1,2}(?::[0-9]{2})?))?)\z",
            )?,
            allow_timestamps: false,
        })
    }

    pub fn with_timestamps(mut self) -> Self {
        self.allow_timestamps = true;
        self
    }

    pub fn read(&self, bytes: &[u8]) -> Result<Value> {
        let text = Self::text(bytes)?;
        let mut parser = Parser::new_from_str(text.strip_prefix('\u{feff}').unwrap_or(&text));
        ensure!(
            parser.next_token()?.0 == Event::StreamStart,
            "Missing YAML stream"
        );
        match parser.next_token()?.0 {
            Event::StreamEnd => return Ok(Value::Null),
            Event::DocumentStart => {}
            _ => bail!("Missing YAML document"),
        }
        let mut aliases = Aliases {
            anchors: HashMap::new(),
            remaining: Self::MAX_EXPANSION_BYTES,
        };
        let document = self.node(&mut parser, 0, &mut aliases)?;
        for expected in [Event::DocumentEnd, Event::StreamEnd] {
            ensure!(
                parser.next_token()?.0 == expected,
                "Expected one YAML document"
            );
        }
        Ok(document)
    }

    pub fn render(&self, value: Value) -> Result<String> {
        let mut yaml = String::new();
        YamlEmitter::new(&mut yaml).dump(&self.yaml(value)?)?;
        Ok(yaml.strip_prefix("---\n").unwrap_or(&yaml).to_owned())
    }

    fn yaml(&self, value: Value) -> Result<Yaml> {
        Ok(match value {
            Value::Null => Yaml::Null,
            Value::Bool(value) => Yaml::Boolean(value),
            Value::Number(value) => Self::yaml_number(value),
            Value::String(value) => self.yaml_string(value)?,
            Value::Array(values) => Yaml::Array(
                values
                    .into_iter()
                    .map(|value| self.yaml(value))
                    .collect::<Result<_>>()?,
            ),
            Value::Object(fields) => Yaml::Hash(
                fields
                    .into_iter()
                    .map(|(name, value)| Ok((self.yaml_string(name)?, self.yaml(value)?)))
                    .collect::<Result<_>>()?,
            ),
        })
    }

    fn yaml_number(value: Number) -> Yaml {
        if let Some(integer) = value.as_i64() {
            return Yaml::Integer(integer);
        }
        let text = value.as_str();
        let Some((mantissa, exponent)) = text.split_once(['e', 'E']) else {
            return Yaml::Real(text.to_owned());
        };
        let fraction = if mantissa.contains('.') { "" } else { ".0" };
        let sign = if exponent.starts_with(['+', '-']) {
            ""
        } else {
            "+"
        };
        Yaml::Real(format!("{mantissa}{fraction}e{sign}{exponent}"))
    }

    fn yaml_string(&self, value: String) -> Result<Yaml> {
        let escaped = |character: char| {
            character.is_control()
                || matches!(
                    character,
                    '\u{2028}' | '\u{2029}' | '\u{feff}' | '\u{fffe}' | '\u{ffff}'
                )
        };
        if !self.integer.is_match(&value)
            && !self.float.is_match(&value)
            && !self.timestamp.is_match(&value)
            && !value.chars().any(escaped)
        {
            return Ok(Yaml::String(value));
        }

        let quoted = serde_json::to_string(&value)?;
        let mut scalar = String::with_capacity(quoted.len());
        for character in quoted.chars() {
            if escaped(character) {
                write!(scalar, "\\u{:04x}", u32::from(character))?;
            } else {
                scalar.push(character);
            }
        }
        Ok(Yaml::Real(scalar))
    }

    pub fn validation_error(error: &anyhow::Error) -> String {
        if let Some(error) = error.downcast_ref::<ScanError>() {
            let mark = error.marker();
            let reason = match error.info() {
                "Duplicate YAML key" | "Expected a string key" => error.info(),
                _ => "Invalid YAML",
            };
            return format!(
                "{reason} at line {}, column {}",
                mark.line(),
                mark.col() + 1
            );
        }
        "Invalid YAML document".into()
    }

    fn text(bytes: &[u8]) -> Result<Cow<'_, str>> {
        let decoder = match bytes.get(..2) {
            Some([0xff, 0xfe]) => u16::from_le_bytes,
            Some([0xfe, 0xff]) => u16::from_be_bytes,
            _ => {
                return std::str::from_utf8(bytes)
                    .map(Cow::Borrowed)
                    .context("Read YAML as UTF-8");
            }
        };
        let (words, remainder) = bytes[2..].as_chunks::<2>();
        ensure!(remainder.is_empty(), "Incomplete UTF-16 code unit in YAML");
        let words: Vec<_> = words.iter().copied().map(decoder).collect();
        String::from_utf16(&words)
            .map(Cow::Owned)
            .context("Read YAML as UTF-16")
    }

    fn node(
        &self,
        parser: &mut Parser<Chars<'_>>,
        depth: usize,
        aliases: &mut Aliases,
    ) -> Result<Value> {
        ensure!(
            depth < Self::MAX_DEPTH,
            "YAML document exceeds the nesting limit"
        );
        let (event, mark) = parser.next_token()?;
        let (value, anchor) = match event {
            Event::Alias(id) => return aliases.expand(id, depth),
            Event::Scalar(text, style, anchor, tag) => {
                let value = match tag {
                    Some(tag) => self.tagged_scalar(text, &tag)?,
                    None if style == TScalarStyle::Plain => self.scalar(text)?,
                    None => Value::String(text),
                };
                (value, anchor)
            }
            Event::SequenceStart(anchor, tag) if Self::is_collection(&tag, "seq") => {
                let mut items = Vec::new();
                while parser.peek()?.0 != Event::SequenceEnd {
                    items.push(self.node(parser, depth + 1, aliases)?);
                }
                parser.next_token()?;
                (Value::Array(items), anchor)
            }
            Event::MappingStart(anchor, tag) if Self::is_collection(&tag, "map") => (
                Value::Object(self.mapping(parser, depth + 1, aliases)?),
                anchor,
            ),
            _ => bail!(
                "Unsupported YAML node at line {} column {}",
                mark.line(),
                mark.col()
            ),
        };
        if anchor != 0 {
            aliases.store(anchor, &value)?;
        }
        Ok(value)
    }

    fn mapping(
        &self,
        parser: &mut Parser<Chars<'_>>,
        depth: usize,
        aliases: &mut Aliases,
    ) -> Result<Map<String, Value>> {
        let mut entries = Map::new();
        while parser.peek()?.0 != Event::MappingEnd {
            let mark = parser.peek()?.1;
            if Self::is_merge_key(&parser.peek()?.0) {
                parser.next_token()?;
                let value = self.node(parser, depth, aliases)?;
                Self::merge(&mut entries, value, mark)?;
                continue;
            }
            let Value::String(key) = self.node(parser, depth, aliases)? else {
                return Err(ScanError::new(mark, "Expected a string key").into());
            };
            Self::insert(&mut entries, key, self.node(parser, depth, aliases)?, mark)?;
        }
        parser.next_token()?;
        Ok(entries)
    }

    fn is_merge_key(event: &Event) -> bool {
        match event {
            Event::Scalar(text, TScalarStyle::Plain, 0, None) => text == "<<",
            Event::Scalar(_, _, 0, Some(tag)) => Self::core_tag(tag) == Some("merge"),
            _ => false,
        }
    }

    fn merge(entries: &mut Map<String, Value>, value: Value, mark: Marker) -> Result<()> {
        let sources = match value {
            Value::Array(sources) => sources,
            source => vec![source],
        };
        for source in sources {
            let Value::Object(mapping) = source else {
                bail!("YAML merge expects a mapping");
            };
            for (key, value) in mapping {
                Self::insert(entries, key, value, mark)?;
            }
        }
        Ok(())
    }

    fn insert(
        entries: &mut Map<String, Value>,
        key: String,
        value: Value,
        mark: Marker,
    ) -> Result<()> {
        if entries.contains_key(&key) {
            return Err(ScanError::new(mark, "Duplicate YAML key").into());
        }
        entries.insert(key, value);
        Ok(())
    }

    fn is_collection(tag: &Option<Tag>, expected: &str) -> bool {
        tag.as_ref()
            .is_none_or(|tag| Self::core_tag(tag) == Some(expected))
    }

    fn core_tag(tag: &Tag) -> Option<&str> {
        (tag.handle == Self::TAG_URI).then_some(tag.suffix.as_str())
    }

    fn tagged_scalar(&self, text: String, tag: &Tag) -> Result<Value> {
        match Self::core_tag(tag) {
            Some("str") => Ok(Value::String(text)),
            Some("int") if self.integer.is_match(&text) => Self::integer(&text).map(Value::Number),
            Some("float") => Self::decimal(&text),
            Some("bool") => Self::boolean(&text.to_ascii_lowercase())
                .map(Value::Bool)
                .context("Invalid YAML boolean"),
            Some("null") => Ok(Value::Null),
            Some("timestamp") if self.allow_timestamps && self.timestamp.is_match(&text) => {
                Ok(Value::String(text))
            }
            _ => bail!("Unsupported explicit YAML tag"),
        }
    }

    fn scalar(&self, text: String) -> Result<Value> {
        if let Some(value) = Self::boolean(&text) {
            return Ok(Value::Bool(value));
        }
        match text.as_str() {
            "" | "~" | "null" | "Null" | "NULL" => return Ok(Value::Null),
            "<<" | "=" => bail!("Unsupported YAML scalar tag"),
            _ => {}
        }
        if self.integer.is_match(&text) {
            return Ok(Value::Number(Self::integer(&text)?));
        }
        if self.float.is_match(&text) {
            return Self::decimal(&text);
        }
        ensure!(
            self.allow_timestamps || !self.timestamp.is_match(&text),
            "Unsupported YAML timestamp"
        );
        Ok(Value::String(text))
    }

    fn boolean(value: &str) -> Option<bool> {
        match value {
            "true" | "True" | "TRUE" | "yes" | "Yes" | "YES" | "on" | "On" | "ON" => Some(true),
            "false" | "False" | "FALSE" | "no" | "No" | "NO" | "off" | "Off" | "OFF" => Some(false),
            _ => None,
        }
    }

    fn decimal(text: &str) -> Result<Value> {
        let clean = text.replace('_', "");
        let mut number = 0.0;
        if clean.contains(':') {
            let digits = clean.strip_prefix(['+', '-']).unwrap_or(&clean);
            let mut power = 1.0;
            for digit in digits.rsplit(':') {
                number += digit.parse::<f64>()? * power;
                power *= 60.0;
            }
            if clean.starts_with('-') {
                number = -number;
            }
        } else {
            number = clean.parse::<f64>().context("Read YAML float")?;
        }
        ensure!(number.is_finite(), "Unsupported YAML float");
        Payload::format_float(number)
            .parse()
            .map(Value::Number)
            .context("Represent YAML float in JSON")
    }

    fn integer(text: &str) -> Result<Number> {
        let digits = text.trim_start_matches(['-', '+']).replace('_', "");
        let (radix, digits) = if let Some(digits) = digits.strip_prefix("0x") {
            (16, digits)
        } else if let Some(digits) = digits.strip_prefix("0b") {
            (2, digits)
        } else if digits.starts_with('0') {
            (8, digits.as_str())
        } else {
            (10, digits.as_str())
        };
        let mut number = BigInt::default();
        if digits.contains(':') {
            for digit in digits.split(':') {
                number = number * 60 + digit.parse::<BigInt>()?;
            }
        } else {
            number = BigInt::parse_bytes(digits.as_bytes(), radix).context("Read YAML integer")?;
        }
        if text.starts_with('-') {
            number = -number;
        }
        number
            .to_string()
            .parse()
            .context("Represent YAML integer in JSON")
    }
}

impl Aliases {
    fn store(&mut self, id: usize, value: &Value) -> Result<()> {
        let (size, depth) = Self::shape(value);
        self.remaining = self
            .remaining
            .checked_sub(size)
            .context("YAML alias expansion exceeds the memory limit")?;
        self.anchors.insert(
            id,
            Anchor {
                value: value.clone(),
                size,
                depth,
            },
        );
        Ok(())
    }

    fn expand(&mut self, id: usize, depth: usize) -> Result<Value> {
        let anchor = self
            .anchors
            .get(&id)
            .context("YAML alias refers to an unknown or recursive anchor")?;
        ensure!(
            depth + anchor.depth < YamlDocument::MAX_DEPTH,
            "YAML alias exceeds the nesting limit"
        );
        self.remaining = self
            .remaining
            .checked_sub(anchor.size)
            .context("YAML alias expansion exceeds the memory limit")?;
        Ok(anchor.value.clone())
    }

    fn shape(value: &Value) -> (usize, usize) {
        let overhead = std::mem::size_of::<Value>();
        let mut size = overhead;
        let mut depth = 0;
        match value {
            Value::Array(children) => {
                for child in children {
                    let (child_size, child_depth) = Self::shape(child);
                    size = size.saturating_add(child_size);
                    depth = depth.max(child_depth + 1);
                }
            }
            Value::Object(children) => {
                for (key, child) in children {
                    let (child_size, child_depth) = Self::shape(child);
                    size = size.saturating_add(key.len()).saturating_add(child_size);
                    depth = depth.max(child_depth + 1);
                }
            }
            Value::String(text) => size = size.saturating_add(text.len()),
            Value::Number(number) => size = size.saturating_add(number.as_str().len()),
            _ => {}
        }
        (size, depth)
    }
}
