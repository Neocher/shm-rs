//! 流式/分块读取审计链 JSON（TASK-20261224-27）。
//!
//! 与纯核心（`audit.rs`）分离：本模块承载 IO。247MB 文件不整体进内存——
//! 峰值内存 = 单 block 的 operations 数组（O(单 block)）。
//!
//! 偏离说明：design 建议用 `serde_json::StreamDeserializer` 逐元素 yield，但
//! `StreamDeserializer` 只处理「空白分隔的自描述值流」（JSONL 式），**不**处理
//! 顶层 JSON 数组 `[ ..., ... ]`（不消费 `[`/`,`/`]`）。故此处实现一个最小顶层
//! 数组分帧扫描器（仅追踪字符串字面量与 `{`/`}`/`[`/`]` 嵌套，约 90 行），
//! 把每个完整元素切片交给 `serde_json::from_slice` 反序列化，坏 JSON →
//! `ParseError`。

use std::io::{BufRead, BufReader, Read};

use crate::audit::{AuditBlock, ParseError};

/// block 源：把 JSON 数组增量吐成 `Result<AuditBlock, ParseError>`。
pub trait BlockSource {
    fn blocks(
        &mut self,
    ) -> Result<Box<dyn Iterator<Item = Result<AuditBlock, ParseError>> + '_>, ParseError>;
}

/// 读一个顶层 JSON 数组 `[{block}, {block}, ...]`，逐元素反序列化。
pub struct JsonArraySource<R: Read> {
    reader: R,
}

impl<R: Read> JsonArraySource<R> {
    pub fn new(reader: R) -> Self {
        Self { reader }
    }
}

impl<R: Read> BlockSource for JsonArraySource<R> {
    fn blocks(
        &mut self,
    ) -> Result<Box<dyn Iterator<Item = Result<AuditBlock, ParseError>> + '_>, ParseError> {
        let iter = JsonArrayIter {
            inner: BufReader::new(&mut self.reader),
            started: false,
            done: false,
        };
        Ok(Box::new(iter))
    }
}

struct JsonArrayIter<'a, R: Read> {
    inner: BufReader<&'a mut R>,
    started: bool,
    done: bool,
}

impl<R: Read> JsonArrayIter<'_, R> {
    fn err(e: impl std::fmt::Display) -> ParseError {
        ParseError::new(e.to_string())
    }

    fn skip_ws(&mut self) -> Result<(), ParseError> {
        loop {
            let buf = self.inner.fill_buf().map_err(Self::err)?;
            let mut n = 0;
            while n < buf.len() && matches!(buf[n], b' ' | b'\t' | b'\n' | b'\r') {
                n += 1;
            }
            if n == 0 {
                break;
            }
            self.inner.consume(n);
        }
        Ok(())
    }

    fn peek(&mut self) -> Result<Option<u8>, ParseError> {
        let buf = self.inner.fill_buf().map_err(Self::err)?;
        Ok(buf.first().copied())
    }

    /// 读取一个平衡的 JSON 元素（首字节须为 `{` 或 `[`），返回其原始字节切片。
    fn read_element(&mut self) -> Result<Vec<u8>, ParseError> {
        let mut out = Vec::new();
        let mut depth: i64 = 0;
        let mut in_string = false;
        let mut escaped = false;
        loop {
            let buf = self.inner.fill_buf().map_err(Self::err)?;
            if buf.is_empty() {
                return Err(Self::err("unexpected EOF in JSON array"));
            }
            let mut consumed = 0;
            let mut closed = false;
            while consumed < buf.len() {
                let b = buf[consumed];
                if in_string {
                    out.push(b);
                    if escaped {
                        escaped = false;
                    } else if b == b'\\' {
                        escaped = true;
                    } else if b == b'"' {
                        in_string = false;
                    }
                    consumed += 1;
                    continue;
                }
                match b {
                    b'"' => {
                        in_string = true;
                        out.push(b);
                        consumed += 1;
                    }
                    b'{' | b'[' => {
                        depth += 1;
                        out.push(b);
                        consumed += 1;
                    }
                    b'}' | b']' => {
                        depth -= 1;
                        out.push(b);
                        consumed += 1;
                        if depth == 0 {
                            closed = true;
                            break;
                        }
                    }
                    _ => {
                        out.push(b);
                        consumed += 1;
                    }
                }
            }
            self.inner.consume(consumed);
            if closed {
                break;
            }
        }
        Ok(out)
    }
}

impl<R: Read> Iterator for JsonArrayIter<'_, R> {
    type Item = Result<AuditBlock, ParseError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }

        if !self.started {
            if let Err(e) = self.skip_ws() {
                self.done = true;
                return Some(Err(e));
            }
            match self.peek() {
                Ok(Some(b'[')) => {
                    self.inner.consume(1);
                    self.started = true;
                }
                Ok(_) => {
                    self.done = true;
                    return Some(Err(Self::err("expected '[' at start of JSON array")));
                }
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            }
        }

        loop {
            if let Err(e) = self.skip_ws() {
                self.done = true;
                return Some(Err(e));
            }
            match self.peek() {
                Ok(None) => {
                    self.done = true;
                    return None;
                }
                Ok(Some(b']')) => {
                    self.inner.consume(1);
                    self.done = true;
                    return None;
                }
                Ok(Some(b',')) => {
                    self.inner.consume(1);
                    continue;
                }
                Ok(Some(_)) => {
                    let elem = match self.read_element() {
                        Ok(v) => v,
                        Err(e) => {
                            self.done = true;
                            return Some(Err(e));
                        }
                    };
                    match serde_json::from_slice::<AuditBlock>(&elem) {
                        Ok(block) => return Some(Ok(block)),
                        Err(e) => {
                            self.done = true;
                            return Some(Err(Self::err(e)));
                        }
                    }
                }
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            }
        }
    }
}
