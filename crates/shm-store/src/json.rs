//! 最小 JSON 解析器（stdlib-only：shm-store 零新外部 crate）。
//!
//! 支持 SnapshotReader / JsonlReader 所需子集：object / array / string / number（int+float）
//! / bool / null。字符串仅 ASCII（fixture 与 02 快照均为 ASCII JSON）。

use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum JsonVal {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Object(BTreeMap<String, JsonVal>),
    Array(Vec<JsonVal>),
}

pub(crate) fn parse(s: &str) -> Result<JsonVal, String> {
    let mut p = Parser {
        b: s.as_bytes(),
        i: 0,
    };
    p.ws();
    let v = p.value()?;
    p.ws();
    if p.i != p.b.len() {
        return Err("trailing content after JSON value".to_string());
    }
    Ok(v)
}

struct Parser<'a> {
    b: &'a [u8],
    i: usize,
}

impl Parser<'_> {
    fn ws(&mut self) {
        while self.i < self.b.len() && matches!(self.b[self.i], b' ' | b'\t' | b'\n' | b'\r') {
            self.i += 1;
        }
    }

    fn value(&mut self) -> Result<JsonVal, String> {
        self.ws();
        match self.b.get(self.i) {
            Some(b'{') => self.object(),
            Some(b'[') => self.array(),
            Some(b'"') => Ok(JsonVal::Str(self.string()?)),
            Some(b't') => self.lit("true", JsonVal::Bool(true)),
            Some(b'f') => self.lit("false", JsonVal::Bool(false)),
            Some(b'n') => self.lit("null", JsonVal::Null),
            Some(c) if c.is_ascii_digit() || *c == b'-' => self.number(),
            _ => Err(format!("unexpected character at byte {}", self.i)),
        }
    }

    fn array(&mut self) -> Result<JsonVal, String> {
        self.i += 1; // consume '['
        let mut items = Vec::new();
        self.ws();
        if self.b.get(self.i) == Some(&b']') {
            self.i += 1;
            return Ok(JsonVal::Array(items));
        }
        loop {
            self.ws();
            let v = self.value()?;
            items.push(v);
            self.ws();
            match self.b.get(self.i) {
                Some(b',') => self.i += 1,
                Some(b']') => {
                    self.i += 1;
                    return Ok(JsonVal::Array(items));
                }
                _ => return Err("expected ',' or ']'".to_string()),
            }
        }
    }

    fn object(&mut self) -> Result<JsonVal, String> {
        self.i += 1; // consume '{'
        let mut map = BTreeMap::new();
        self.ws();
        if self.b.get(self.i) == Some(&b'}') {
            self.i += 1;
            return Ok(JsonVal::Object(map));
        }
        loop {
            self.ws();
            if self.b.get(self.i) != Some(&b'"') {
                return Err("expected string key".to_string());
            }
            let key = self.string()?;
            self.ws();
            if self.b.get(self.i) != Some(&b':') {
                return Err("expected ':' after key".to_string());
            }
            self.i += 1;
            let val = self.value()?;
            map.insert(key, val);
            self.ws();
            match self.b.get(self.i) {
                Some(b',') => self.i += 1,
                Some(b'}') => {
                    self.i += 1;
                    return Ok(JsonVal::Object(map));
                }
                _ => return Err("expected ',' or '}'".to_string()),
            }
        }
    }

    fn string(&mut self) -> Result<String, String> {
        self.i += 1; // consume '"'
        let mut out = String::new();
        loop {
            match self.b.get(self.i) {
                None => return Err("unterminated string".to_string()),
                Some(b'"') => {
                    self.i += 1;
                    return Ok(out);
                }
                Some(b'\\') => {
                    self.i += 1;
                    let esc = *self.b.get(self.i).ok_or("unterminated escape")?;
                    let ch = match esc {
                        b'"' => '"',
                        b'\\' => '\\',
                        b'/' => '/',
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        _ => return Err(format!("unsupported escape \\x{:02x}", esc)),
                    };
                    out.push(ch);
                    self.i += 1;
                }
                Some(&c) => {
                    if c >= 0x80 {
                        return Err("non-ASCII in string (fixtures are ASCII)".to_string());
                    }
                    out.push(c as char);
                    self.i += 1;
                }
            }
        }
    }

    fn number(&mut self) -> Result<JsonVal, String> {
        let start = self.i;
        if self.b.get(self.i) == Some(&b'-') {
            self.i += 1;
        }
        while self.b.get(self.i).is_some_and(|c| c.is_ascii_digit()) {
            self.i += 1;
        }
        let mut is_float = false;
        if self.b.get(self.i) == Some(&b'.') {
            is_float = true;
            self.i += 1;
            while self.b.get(self.i).is_some_and(|c| c.is_ascii_digit()) {
                self.i += 1;
            }
        }
        if matches!(self.b.get(self.i), Some(b'e') | Some(b'E')) {
            is_float = true;
            self.i += 1;
            if matches!(self.b.get(self.i), Some(b'+') | Some(b'-')) {
                self.i += 1;
            }
            while self.b.get(self.i).is_some_and(|c| c.is_ascii_digit()) {
                self.i += 1;
            }
        }
        let s = std::str::from_utf8(&self.b[start..self.i]).map_err(|_| "bad number")?;
        if is_float {
            s.parse::<f64>()
                .map(JsonVal::Float)
                .map_err(|_| "bad float".to_string())
        } else {
            s.parse::<i64>()
                .map(JsonVal::Int)
                .map_err(|_| "bad integer".to_string())
        }
    }

    fn lit(&mut self, word: &str, val: JsonVal) -> Result<JsonVal, String> {
        let end = self.i + word.len();
        if self.b.get(self.i..end) == Some(word.as_bytes()) {
            self.i = end;
            Ok(val)
        } else {
            Err("bad literal".to_string())
        }
    }
}
