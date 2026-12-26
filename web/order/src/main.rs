//! `pondra-page-order FILE.wasm`: puts a module's functions in an order in which like ones are side by side, in place.
//!
//! A page downloads the module compressed, and a compressor finds what it has seen only a little way back: 4 MB for brotli,
//! 32 KB for gzip, of the module's 68. wasm-bindgen writes the functions by their size, the biggest first. By their type and
//! then their own bytes, the copies that Rust makes of one generic function for many types meet: brotli's 12.10 MB became
//! 11.48, gzip's 19.6 became 16.8 (12-26), of the same functions, which run as they did.
//!
//! And the order is told by the functions alone, so a change moves its own and not the rest of the module.
use std::error::Error;
use wasm_encoder::reencode::{Error as Refused, Reencode};
use wasm_encoder::{CodeSection, FunctionSection, Module};
use wasmparser::{CodeSectionReader, FunctionBody, FunctionSectionReader, Parser, Payload, TypeRef};

/// The module's own functions, as they were and as they come.
struct Functions<'a> {
    imported: u32, // (these keep their numbers, before all others)
    types: Vec<u32>,
    bodies: Vec<FunctionBody<'a>>,
    order: Vec<usize>, // (which comes at each place)
    place: Vec<u32>,   // (where each has gone)
}

impl<'a> Functions<'a> {
    fn read(wasm: &'a [u8]) -> Result<Self, Box<dyn Error>> {
        let (mut imported, mut types, mut bodies) = (0, vec![], vec![]);
        for part in Parser::new(0).parse_all(wasm) {
            match part? {
                Payload::ImportSection(s) => {
                    for import in s.into_imports() {
                        imported += u32::from(matches!(import?.ty, TypeRef::Func(_) | TypeRef::FuncExact(_)));
                    }
                }
                Payload::FunctionSection(s) => types = s.into_iter().collect::<Result<_, _>>()?,
                Payload::CodeSectionEntry(body) => bodies.push(body),
                // (one that isn't known here may hold functions' numbers, which would be wrong after)
                Payload::CustomSection(s) if s.name() != "target_features" => return Err(format!("a section named {} isn't known here", s.name()).into()),
                _ => {}
            }
        }
        let mut order: Vec<usize> = (0..bodies.len()).collect();
        order.sort_by_key(|&f| (types[f], bodies[f].as_bytes()));
        let mut place = vec![0; order.len()];
        order.iter().enumerate().for_each(|(at, &f)| place[f] = at as u32);
        Ok(Functions { imported, types, bodies, order, place })
    }
}

impl Reencode for Functions<'_> {
    type Error = std::convert::Infallible;

    fn function_index(&mut self, f: u32) -> Result<u32, Refused<Self::Error>> {
        Ok(match f.checked_sub(self.imported) {
            Some(own) => self.imported + self.place[own as usize],
            None => f,
        })
    }

    fn parse_function_section(&mut self, functions: &mut FunctionSection, _: FunctionSectionReader<'_>) -> Result<(), Refused<Self::Error>> {
        self.order.iter().for_each(|&f| {
            functions.function(self.types[f]);
        });
        Ok(())
    }

    fn parse_code_section(&mut self, code: &mut CodeSection, _: CodeSectionReader<'_>) -> Result<(), Refused<Self::Error>> {
        for at in 0..self.order.len() {
            let body = self.bodies[self.order[at]].clone();
            self.parse_function_body(code, body)?;
        }
        Ok(())
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let file = std::env::args().nth(1).ok_or("pondra-page-order FILE.wasm")?;
    let wasm = std::fs::read(&file)?;
    let mut module = Module::new();
    Functions::read(&wasm)?.parse_core_module(&mut module, Parser::new(0), &wasm).map_err(|e| e.to_string())?;
    Ok(std::fs::write(&file, module.finish())?)
}
