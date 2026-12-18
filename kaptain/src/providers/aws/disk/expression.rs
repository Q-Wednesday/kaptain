// Copyright 2026 The Kaptain Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Parse disk expressions once and evaluate them with exact decimal arithmetic.

use num_bigint::BigInt;
use num_rational::BigRational;

use super::{DiskInputs, NON_POSITIVE_SIZE};

const MAX_DEPTH: u8 = 32;

#[derive(Default)]
pub(super) struct Expression {
    ops: Vec<Op>,
    pub(super) uses_machine: bool,
    pub(super) uses_ephemeral: bool,
}

enum Op {
    Number(BigRational),
    Cpu,
    Memory,
    Ephemeral,
    Binary(Binary),
}

enum Binary {
    Add,
    Subtract,
    Multiply,
    Divide,
    Min,
    Max,
}

impl Expression {
    pub(super) fn parse(input: &str) -> Option<Self> {
        let mut parser = Parser {
            input,
            output: Self::default(),
        };
        parser.expression(0, 0)?;
        parser.input.trim().is_empty().then_some(parser.output)
    }

    // Unknown operands defer the result, but a known zero divisor is always invalid.
    pub(super) fn evaluate_gib(
        &self,
        machine: Option<DiskInputs>,
    ) -> Result<Option<i64>, &'static str> {
        let mut stack: Vec<Option<BigRational>> = Vec::new();
        for op in &self.ops {
            let value = match op {
                Op::Number(n) => Some(n.clone()),
                Op::Cpu => machine.map(|m| BigRational::from_integer(m.vcpus.into())),
                Op::Memory => machine.map(|m| BigRational::new(m.memory_mib.into(), 1024.into())),
                Op::Ephemeral => None,
                Op::Binary(operator) => {
                    let rhs = stack.pop().expect("parsed right operand");
                    let lhs = stack.pop().expect("parsed left operand");
                    if matches!(operator, Binary::Divide)
                        && rhs.as_ref().is_some_and(|n| n.numer() == &BigInt::ZERO)
                    {
                        return Err("division by zero");
                    }
                    lhs.zip(rhs).map(|(a, b)| match operator {
                        Binary::Add => a + b,
                        Binary::Subtract => a - b,
                        Binary::Multiply => a * b,
                        Binary::Divide => a / b,
                        Binary::Min => a.min(b),
                        Binary::Max => a.max(b),
                    })
                }
            };
            stack.push(value);
        }
        let Some(value) = stack.pop().flatten() else {
            return Ok(None);
        };
        if value.numer() <= &BigInt::ZERO {
            return Err(NON_POSITIVE_SIZE);
        }
        // Truncate only the final positive result. Values beyond i64 exceed every EBS limit.
        Ok(Some(i64::try_from(value.to_integer()).unwrap_or(i64::MAX)))
    }
}

struct Parser<'a> {
    input: &'a str,
    output: Expression,
}

impl Parser<'_> {
    fn take(&mut self, token: &str) -> bool {
        let Some(rest) = self.input.trim_start().strip_prefix(token) else {
            return false;
        };
        self.input = rest;
        true
    }

    // Emit postfix instructions. Bound recursion for deeply nested user input.
    fn expression(&mut self, precedence: u8, depth: u8) -> Option<()> {
        if depth > MAX_DEPTH {
            return None;
        }
        self.operand(depth + 1)?;
        loop {
            let (level, apply) = match self.input.trim_start().as_bytes().first() {
                Some(b'+') => (1, Binary::Add),
                Some(b'-') => (1, Binary::Subtract),
                Some(b'*') => (2, Binary::Multiply),
                Some(b'/') => (2, Binary::Divide),
                _ => break,
            };
            if level <= precedence {
                break;
            }
            self.input = &self.input.trim_start()[1..];
            self.expression(level, depth + 1)?;
            self.output.ops.push(Op::Binary(apply));
        }
        Some(())
    }

    fn operand(&mut self, depth: u8) -> Option<()> {
        self.input = self.input.trim_start();
        let op = if self.take("$VCPU") {
            self.output.uses_machine = true;
            Op::Cpu
        } else if self.take("$MEMORY_GIB") {
            self.output.uses_machine = true;
            Op::Memory
        } else if self.take("$EPHEMERAL_MIN_DISK_GIB") {
            self.output.uses_ephemeral = true;
            Op::Ephemeral
        } else if self.take("(") {
            self.expression(0, depth)?;
            return self.take(")").then_some(());
        } else if self.take("min") {
            self.arguments(depth)?;
            Op::Binary(Binary::Min)
        } else if self.take("max") {
            self.arguments(depth)?;
            Op::Binary(Binary::Max)
        } else {
            Op::Number(self.number()?)
        };
        self.output.ops.push(op);
        Some(())
    }

    fn arguments(&mut self, depth: u8) -> Option<()> {
        self.take("(").then_some(())?;
        self.expression(0, depth)?;
        self.take(",").then_some(())?;
        self.expression(0, depth)?;
        self.take(")").then_some(())
    }

    fn number(&mut self) -> Option<BigRational> {
        let rest = self
            .input
            .trim_start_matches(|c: char| c.is_ascii_digit() || c == '.');
        // Parse decimal literals exactly so flooring 0.29 * 100 yields 29 GiB.
        let literal = &self.input[..self.input.len() - rest.len()];
        let (whole, fraction) = literal.split_once('.').unwrap_or((literal, ""));
        let numerator = format!("{whole}{fraction}").parse().ok()?;
        self.input = rest;
        Some(BigRational::new(
            numerator,
            BigInt::from(10).pow(fraction.len() as u32),
        ))
    }
}
