#![forbid(unsafe_code)]

//! Idiomatic bidirectional `serde` serializer & deserializer between Rust types
//! and Erlang [`Term`] (`serde_etf`):
//! - `bool` <-> `true` / `false` atoms
//! - `String` / `&str` <-> UTF-8 `Binary` (also accepts Erlang charlist on deserialize)
//! - `Option<T>` <-> `nil` / `undefined` vs `T`
//! - `Result<T, E>` <-> `{ok, T}` / `{error, E}`
//! - Unit struct (`NoLiquidity`) <-> `snake_case` atom (`no_liquidity`)
//! - Named struct <-> Erlang Map `#{field => val}` (AND positional tuple args via [`from_tuple_args`])
//! - Enum variants <-> `snake_case` atom (unit), `{tag, val}` (newtype), `{tag, a, b}` (tuple), `{tag, #{...}}` (struct)

use serde::de::{
    self, DeserializeOwned, DeserializeSeed, EnumAccess, IntoDeserializer, MapAccess, SeqAccess,
    VariantAccess, Visitor,
};
use serde::ser::{
    self, Serialize, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant,
    SerializeTuple, SerializeTupleStruct, SerializeTupleVariant,
};

use crate::error::EtfError;
use crate::term::{BigInt, Term};

/// Converts a Rust `PascalCase` or `camelCase` identifier to Erlang `snake_case`.
///
/// Examples:
/// - `"NoLiquidity"` -> `"no_liquidity"`
/// - `"PlaceBid"` -> `"place_bid"`
/// - `"Ok"` -> `"ok"`
/// - `"Err"` -> `"err"` (note: `Result::Err` is explicitly mapped to `"error"`!)
pub fn to_snake_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    let chars: Vec<char> = name.chars().collect();
    for (i, &c) in chars.iter().enumerate() {
        if c.is_ascii_uppercase() {
            if i > 0 {
                let prev = chars[i - 1];
                let next_is_lower = chars.get(i + 1).is_some_and(char::is_ascii_lowercase);
                if prev.is_ascii_lowercase()
                    || prev.is_ascii_digit()
                    || (prev.is_ascii_uppercase() && next_is_lower)
                {
                    out.push('_');
                }
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// Maps a Rust enum name + variant name to canonical Erlang atom name.
/// Specifically maps `Result::Ok` -> `"ok"` and `Result::Err` -> `"error"`.
fn canonical_variant_atom(enum_name: &str, variant: &str) -> String {
    if enum_name == "Result" {
        match variant {
            "Ok" => return String::from("ok"),
            "Err" => return String::from("error"),
            _ => {}
        }
    }
    to_snake_case(variant)
}

/// Serializes any `serde::Serialize` Rust value into an idiomatic Erlang [`Term`].
///
/// # Errors
///
/// Returns [`EtfError::Serde`] if serialization fails.
pub fn to_term<T: Serialize + ?Sized>(value: &T) -> Result<Term, EtfError> {
    value.serialize(TermSerializer)
}

/// Deserializes an Erlang [`Term`] into any `serde::Deserialize` Rust value.
///
/// # Errors
///
/// Returns [`EtfError::Serde`] if `term` does not match the target Rust schema.
pub fn from_term<T: DeserializeOwned>(term: &Term) -> Result<T, EtfError> {
    T::deserialize(TermDeserializer(term))
}

/// Deserializes positional Erlang tuple arguments (`&elems[1..]` of `{tag, arg1, arg2}`)
/// directly into a named Rust message struct (e.g. `PlaceBid { price, qty }`) or unit struct (`Depth`).
///
/// # Errors
///
/// Returns [`EtfError::Serde`] if arity or element types do not match `T`.
pub fn from_tuple_args<T: DeserializeOwned>(args: &[Term]) -> Result<T, EtfError> {
    T::deserialize(TupleArgsDeserializer(args))
}

/// Encodes a Rust message struct into an Erlang tagged request term:
/// - Unit struct (`Depth`) -> `Atom(tag)`
/// - Field-bearing struct (`PlaceBid { price: 65000, qty: 2 }`) -> `Tuple([Atom(tag), 65000, 2])`
///
/// # Errors
///
/// Returns [`EtfError::Serde`] if `value` cannot be encoded as a tagged tuple.
pub fn to_tagged_tuple<T: Serialize + ?Sized>(tag: &str, value: &T) -> Result<Term, EtfError> {
    value.serialize(TaggedTupleSerializer { tag })
}

// ============================================================================
// Serializer: Rust -> Erlang Term
// ============================================================================

struct TermSerializer;

impl ser::Serializer for TermSerializer {
    type Ok = Term;
    type Error = EtfError;

    type SerializeSeq = SeqSer;
    type SerializeTuple = TupleSer;
    type SerializeTupleStruct = TupleSer;
    type SerializeTupleVariant = TupleVariantSer;
    type SerializeMap = MapSer;
    type SerializeStruct = StructMapSer;
    type SerializeStructVariant = StructVariantSer;

    fn serialize_bool(self, v: bool) -> Result<Term, EtfError> {
        Ok(Term::atom(if v { "true" } else { "false" }))
    }

    fn serialize_i8(self, v: i8) -> Result<Term, EtfError> {
        Ok(Term::FixInt(i64::from(v)))
    }

    fn serialize_i16(self, v: i16) -> Result<Term, EtfError> {
        Ok(Term::FixInt(i64::from(v)))
    }

    fn serialize_i32(self, v: i32) -> Result<Term, EtfError> {
        Ok(Term::FixInt(i64::from(v)))
    }

    fn serialize_i64(self, v: i64) -> Result<Term, EtfError> {
        Ok(Term::FixInt(v))
    }

    fn serialize_i128(self, v: i128) -> Result<Term, EtfError> {
        Ok(Term::from_bigint(BigInt::from_i128(v)))
    }

    fn serialize_u8(self, v: u8) -> Result<Term, EtfError> {
        Ok(Term::FixInt(i64::from(v)))
    }

    fn serialize_u16(self, v: u16) -> Result<Term, EtfError> {
        Ok(Term::FixInt(i64::from(v)))
    }

    fn serialize_u32(self, v: u32) -> Result<Term, EtfError> {
        Ok(Term::FixInt(i64::from(v)))
    }

    fn serialize_u64(self, v: u64) -> Result<Term, EtfError> {
        Ok(Term::from_u64(v))
    }

    fn serialize_u128(self, v: u128) -> Result<Term, EtfError> {
        Ok(Term::from_bigint(BigInt::from_u128(v)))
    }

    fn serialize_f32(self, v: f32) -> Result<Term, EtfError> {
        Ok(Term::Float(f64::from(v)))
    }

    fn serialize_f64(self, v: f64) -> Result<Term, EtfError> {
        Ok(Term::Float(v))
    }

    fn serialize_char(self, v: char) -> Result<Term, EtfError> {
        Ok(Term::FixInt(i64::from(v as u32)))
    }

    fn serialize_str(self, v: &str) -> Result<Term, EtfError> {
        Ok(Term::Binary(v.as_bytes().to_vec()))
    }

    fn serialize_bytes(self, v: &[u8]) -> Result<Term, EtfError> {
        Ok(Term::Binary(v.to_vec()))
    }

    fn serialize_none(self) -> Result<Term, EtfError> {
        Ok(Term::atom("nil"))
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Term, EtfError> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<Term, EtfError> {
        Ok(Term::atom("ok"))
    }

    fn serialize_unit_struct(self, name: &'static str) -> Result<Term, EtfError> {
        Ok(Term::atom(to_snake_case(name)))
    }

    fn serialize_unit_variant(
        self,
        name: &'static str,
        _variant_index: u32,
        variant: &'static str,
    ) -> Result<Term, EtfError> {
        Ok(Term::atom(canonical_variant_atom(name, variant)))
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<Term, EtfError> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Term, EtfError> {
        let tag = Term::atom(canonical_variant_atom(name, variant));
        let inner = value.serialize(self)?;
        Ok(Term::Tuple(vec![tag, inner]))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, EtfError> {
        Ok(SeqSer {
            elems: Vec::with_capacity(len.unwrap_or(0)),
        })
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, EtfError> {
        Ok(TupleSer {
            elems: Vec::with_capacity(len),
        })
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, EtfError> {
        Ok(TupleSer {
            elems: Vec::with_capacity(len),
        })
    }

    fn serialize_tuple_variant(
        self,
        name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, EtfError> {
        let mut elems = Vec::with_capacity(len + 1);
        elems.push(Term::atom(canonical_variant_atom(name, variant)));
        Ok(TupleVariantSer { elems })
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, EtfError> {
        Ok(MapSer {
            entries: Vec::with_capacity(len.unwrap_or(0)),
            pending_key: None,
        })
    }

    fn serialize_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, EtfError> {
        Ok(StructMapSer {
            entries: Vec::with_capacity(len),
        })
    }

    fn serialize_struct_variant(
        self,
        name: &'static str,
        _variant_index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStructVariant, EtfError> {
        Ok(StructVariantSer {
            tag: canonical_variant_atom(name, variant),
            entries: Vec::with_capacity(len),
        })
    }
}

struct SeqSer {
    elems: Vec<Term>,
}

impl SerializeSeq for SeqSer {
    type Ok = Term;
    type Error = EtfError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), EtfError> {
        self.elems.push(value.serialize(TermSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Term, EtfError> {
        Ok(Term::list(self.elems))
    }
}

struct TupleSer {
    elems: Vec<Term>,
}

impl SerializeTuple for TupleSer {
    type Ok = Term;
    type Error = EtfError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), EtfError> {
        self.elems.push(value.serialize(TermSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Term, EtfError> {
        Ok(Term::Tuple(self.elems))
    }
}

impl SerializeTupleStruct for TupleSer {
    type Ok = Term;
    type Error = EtfError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), EtfError> {
        self.elems.push(value.serialize(TermSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Term, EtfError> {
        Ok(Term::Tuple(self.elems))
    }
}

struct TupleVariantSer {
    elems: Vec<Term>,
}

impl SerializeTupleVariant for TupleVariantSer {
    type Ok = Term;
    type Error = EtfError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), EtfError> {
        self.elems.push(value.serialize(TermSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Term, EtfError> {
        Ok(Term::Tuple(self.elems))
    }
}

struct MapSer {
    entries: Vec<(Term, Term)>,
    pending_key: Option<Term>,
}

impl SerializeMap for MapSer {
    type Ok = Term;
    type Error = EtfError;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), EtfError> {
        self.pending_key = Some(key.serialize(TermSerializer)?);
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), EtfError> {
        let k = self
            .pending_key
            .take()
            .ok_or_else(|| EtfError::Serde(String::from("serialize_value without key")))?;
        let v = value.serialize(TermSerializer)?;
        self.entries.push((k, v));
        Ok(())
    }

    fn end(self) -> Result<Term, EtfError> {
        Ok(Term::Map(self.entries))
    }
}

struct StructMapSer {
    entries: Vec<(Term, Term)>,
}

impl SerializeStruct for StructMapSer {
    type Ok = Term;
    type Error = EtfError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), EtfError> {
        self.entries
            .push((Term::atom(key), value.serialize(TermSerializer)?));
        Ok(())
    }

    fn end(self) -> Result<Term, EtfError> {
        Ok(Term::Map(self.entries))
    }
}

struct StructVariantSer {
    tag: String,
    entries: Vec<(Term, Term)>,
}

impl SerializeStructVariant for StructVariantSer {
    type Ok = Term;
    type Error = EtfError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), EtfError> {
        self.entries
            .push((Term::atom(key), value.serialize(TermSerializer)?));
        Ok(())
    }

    fn end(self) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::Map(self.entries)]))
    }
}

// ============================================================================
// Tagged Tuple Request Serializer (`{tag, field1, field2}` / `tag`)
// ============================================================================

struct TaggedTupleSerializer<'a> {
    tag: &'a str,
}

struct TaggedStructSer {
    elems: Vec<Term>,
}

impl SerializeStruct for TaggedStructSer {
    type Ok = Term;
    type Error = EtfError;

    fn serialize_field<T: Serialize + ?Sized>(
        &mut self,
        _key: &'static str,
        value: &T,
    ) -> Result<(), EtfError> {
        self.elems.push(value.serialize(TermSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Term, EtfError> {
        if self.elems.len() == 1 {
            Ok(self.elems.into_iter().next().unwrap_or(Term::Nil))
        } else {
            Ok(Term::Tuple(self.elems))
        }
    }
}

impl SerializeTupleStruct for TaggedStructSer {
    type Ok = Term;
    type Error = EtfError;

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), EtfError> {
        self.elems.push(value.serialize(TermSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Term, EtfError> {
        if self.elems.len() == 1 {
            Ok(self.elems.into_iter().next().unwrap_or(Term::Nil))
        } else {
            Ok(Term::Tuple(self.elems))
        }
    }
}

impl ser::Serializer for TaggedTupleSerializer<'_> {
    type Ok = Term;
    type Error = EtfError;
    type SerializeSeq = ser::Impossible<Term, EtfError>;
    type SerializeTuple = ser::Impossible<Term, EtfError>;
    type SerializeTupleStruct = TaggedStructSer;
    type SerializeTupleVariant = ser::Impossible<Term, EtfError>;
    type SerializeMap = ser::Impossible<Term, EtfError>;
    type SerializeStruct = TaggedStructSer;
    type SerializeStructVariant = ser::Impossible<Term, EtfError>;

    fn serialize_unit(self) -> Result<Term, EtfError> {
        Ok(Term::atom(self.tag))
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<Term, EtfError> {
        Ok(Term::atom(self.tag))
    }

    fn serialize_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, EtfError> {
        let mut elems = Vec::with_capacity(len + 1);
        elems.push(Term::atom(self.tag));
        Ok(TaggedStructSer { elems })
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, EtfError> {
        let mut elems = Vec::with_capacity(len + 1);
        elems.push(Term::atom(self.tag));
        Ok(TaggedStructSer { elems })
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![
            Term::atom(self.tag),
            value.serialize(TermSerializer)?,
        ]))
    }

    fn serialize_bool(self, v: bool) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![
            Term::atom(self.tag),
            TermSerializer.serialize_bool(v)?,
        ]))
    }
    fn serialize_i8(self, v: i8) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::FixInt(i64::from(v))]))
    }
    fn serialize_i16(self, v: i16) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::FixInt(i64::from(v))]))
    }
    fn serialize_i32(self, v: i32) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::FixInt(i64::from(v))]))
    }
    fn serialize_i64(self, v: i64) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::FixInt(v)]))
    }
    fn serialize_i128(self, v: i128) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![
            Term::atom(self.tag),
            Term::from_bigint(BigInt::from_i128(v)),
        ]))
    }
    fn serialize_u8(self, v: u8) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::FixInt(i64::from(v))]))
    }
    fn serialize_u16(self, v: u16) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::FixInt(i64::from(v))]))
    }
    fn serialize_u32(self, v: u32) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::FixInt(i64::from(v))]))
    }
    fn serialize_u64(self, v: u64) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::from_u64(v)]))
    }
    fn serialize_u128(self, v: u128) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![
            Term::atom(self.tag),
            Term::from_bigint(BigInt::from_u128(v)),
        ]))
    }
    fn serialize_f32(self, v: f32) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::Float(f64::from(v))]))
    }
    fn serialize_f64(self, v: f64) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::Float(v)]))
    }
    fn serialize_char(self, v: char) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::FixInt(i64::from(v as u32))]))
    }
    fn serialize_str(self, v: &str) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::Binary(v.as_bytes().to_vec())]))
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::Binary(v.to_vec())]))
    }
    fn serialize_none(self) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), Term::atom("nil")]))
    }
    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![Term::atom(self.tag), value.serialize(TermSerializer)?]))
    }
    fn serialize_unit_variant(
        self,
        name: &'static str,
        idx: u32,
        variant: &'static str,
    ) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![
            Term::atom(self.tag),
            TermSerializer.serialize_unit_variant(name, idx, variant)?,
        ]))
    }
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        idx: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Term, EtfError> {
        Ok(Term::Tuple(vec![
            Term::atom(self.tag),
            TermSerializer.serialize_newtype_variant(name, idx, variant, value)?,
        ]))
    }
    fn serialize_seq(self, _len: Option<usize>) -> Result<Self::SerializeSeq, EtfError> {
        Err(EtfError::Serde(String::from("expected struct for to_tagged_tuple")))
    }
    fn serialize_tuple(self, _len: usize) -> Result<Self::SerializeTuple, EtfError> {
        Err(EtfError::Serde(String::from("expected struct for to_tagged_tuple")))
    }
    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _idx: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeTupleVariant, EtfError> {
        Err(EtfError::Serde(String::from("expected struct for to_tagged_tuple")))
    }
    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, EtfError> {
        Err(EtfError::Serde(String::from("expected struct for to_tagged_tuple")))
    }
    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _idx: u32,
        _variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, EtfError> {
        Err(EtfError::Serde(String::from("expected struct for to_tagged_tuple")))
    }
}

// ============================================================================
// Deserializer: Erlang Term -> Rust
// ============================================================================

#[derive(Clone, Copy)]
struct TermDeserializer<'de>(&'de Term);

fn term_to_i128(term: &Term) -> Result<i128, EtfError> {
    match term {
        Term::FixInt(v) => Ok(i128::from(*v)),
        Term::BigInt(bi) => bi
            .to_i128()
            .ok_or_else(|| EtfError::Serde(String::from("integer out of i128 range"))),
        other => Err(EtfError::Serde(format!("expected integer, got {other:?}"))),
    }
}

fn term_to_u128(term: &Term) -> Result<u128, EtfError> {
    match term {
        Term::FixInt(v) => u128::try_from(*v)
            .map_err(|_| EtfError::Serde(format!("negative integer {v} for unsigned type"))),
        Term::BigInt(bi) => bi
            .to_u128()
            .ok_or_else(|| EtfError::Serde(String::from("integer out of u128 range"))),
        other => Err(EtfError::Serde(format!("expected integer, got {other:?}"))),
    }
}

fn term_to_string(term: &Term) -> Result<String, EtfError> {
    match term {
        Term::Binary(bytes) => String::from_utf8(bytes.clone())
            .map_err(|_| EtfError::Serde(String::from("binary is not valid UTF-8"))),
        Term::Atom(s) => Ok(s.clone()),
        Term::Nil => Ok(String::new()),
        Term::List(elems) => {
            let mut s = String::with_capacity(elems.len());
            for e in elems {
                let code = e
                    .as_u64()
                    .and_then(|v| u32::try_from(v).ok())
                    .and_then(char::from_u32)
                    .ok_or_else(|| {
                        EtfError::Serde(String::from("list is not a valid Erlang charlist"))
                    })?;
                s.push(code);
            }
            Ok(s)
        }
        other => Err(EtfError::Serde(format!("expected string/binary/charlist, got {other:?}"))),
    }
}

impl<'de> de::Deserializer<'de> for TermDeserializer<'de> {
    type Error = EtfError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        match self.0 {
            Term::Atom(s) if s == "true" => visitor.visit_bool(true),
            Term::Atom(s) if s == "false" => visitor.visit_bool(false),
            Term::Atom(s) if s == "nil" || s == "undefined" => visitor.visit_none(),
            Term::Atom(s) => visitor.visit_borrowed_str(s),
            Term::FixInt(v) => visitor.visit_i64(*v),
            Term::BigInt(bi) => {
                if let Some(u) = bi.to_u64() {
                    visitor.visit_u64(u)
                } else if let Some(i) = bi.to_i128() {
                    visitor.visit_i128(i)
                } else if let Some(u) = bi.to_u128() {
                    visitor.visit_u128(u)
                } else {
                    Err(EtfError::Serde(String::from("BigInt exceeds 128-bit range")))
                }
            }
            Term::Float(f) => visitor.visit_f64(*f),
            Term::Binary(b) => visitor.visit_borrowed_bytes(b),
            Term::Nil => visitor.visit_seq(SliceSeqAccess { slice: &[] }),
            Term::List(elems) | Term::Tuple(elems) => {
                visitor.visit_seq(SliceSeqAccess { slice: elems })
            }
            Term::Map(entries) => visitor.visit_map(EntriesMapAccess {
                entries,
                idx: 0,
                expect_val: false,
            }),
            other => Err(EtfError::Serde(format!(
                "unsupported Erlang term in deserialize_any: {other:?}"
            ))),
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        match self.0 {
            Term::Atom(s) if s == "true" => visitor.visit_bool(true),
            Term::Atom(s) if s == "false" => visitor.visit_bool(false),
            other => Err(EtfError::Serde(format!("expected bool atom, got {other:?}"))),
        }
    }

    fn deserialize_i8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        let v = i8::try_from(term_to_i128(self.0)?)
            .map_err(|_| EtfError::Serde(String::from("i8 overflow")))?;
        visitor.visit_i8(v)
    }

    fn deserialize_i16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        let v = i16::try_from(term_to_i128(self.0)?)
            .map_err(|_| EtfError::Serde(String::from("i16 overflow")))?;
        visitor.visit_i16(v)
    }

    fn deserialize_i32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        let v = i32::try_from(term_to_i128(self.0)?)
            .map_err(|_| EtfError::Serde(String::from("i32 overflow")))?;
        visitor.visit_i32(v)
    }

    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        let v = i64::try_from(term_to_i128(self.0)?)
            .map_err(|_| EtfError::Serde(String::from("i64 overflow")))?;
        visitor.visit_i64(v)
    }

    fn deserialize_i128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        visitor.visit_i128(term_to_i128(self.0)?)
    }

    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        let v = u8::try_from(term_to_u128(self.0)?)
            .map_err(|_| EtfError::Serde(String::from("u8 overflow")))?;
        visitor.visit_u8(v)
    }

    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        let v = u16::try_from(term_to_u128(self.0)?)
            .map_err(|_| EtfError::Serde(String::from("u16 overflow")))?;
        visitor.visit_u16(v)
    }

    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        let v = u32::try_from(term_to_u128(self.0)?)
            .map_err(|_| EtfError::Serde(String::from("u32 overflow")))?;
        visitor.visit_u32(v)
    }

    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        let v = u64::try_from(term_to_u128(self.0)?)
            .map_err(|_| EtfError::Serde(String::from("u64 overflow")))?;
        visitor.visit_u64(v)
    }

    fn deserialize_u128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        visitor.visit_u128(term_to_u128(self.0)?)
    }

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
        match self.0 {
            Term::Float(f) => visitor.visit_f32(*f as f32),
            Term::FixInt(i) => visitor.visit_f32(*i as f32),
            other => Err(EtfError::Serde(format!("expected float, got {other:?}"))),
        }
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        #[allow(clippy::cast_precision_loss)]
        match self.0 {
            Term::Float(f) => visitor.visit_f64(*f),
            Term::FixInt(i) => visitor.visit_f64(*i as f64),
            other => Err(EtfError::Serde(format!("expected float, got {other:?}"))),
        }
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        let code = u32::try_from(term_to_u128(self.0)?)
            .ok()
            .and_then(char::from_u32)
            .ok_or_else(|| EtfError::Serde(String::from("invalid Unicode char code")))?;
        visitor.visit_char(code)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        match self.0 {
            Term::Binary(bytes) => {
                let s = std::str::from_utf8(bytes)
                    .map_err(|_| EtfError::Serde(String::from("binary is not UTF-8")))?;
                visitor.visit_borrowed_str(s)
            }
            Term::Atom(s) => visitor.visit_borrowed_str(s),
            _ => visitor.visit_string(term_to_string(self.0)?),
        }
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        visitor.visit_string(term_to_string(self.0)?)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        match self.0 {
            Term::Binary(bytes) => visitor.visit_borrowed_bytes(bytes),
            Term::Nil => visitor.visit_borrowed_bytes(&[]),
            Term::List(elems) => {
                let mut out = Vec::with_capacity(elems.len());
                for e in elems {
                    let b = e
                        .as_u64()
                        .and_then(|v| u8::try_from(v).ok())
                        .ok_or_else(|| EtfError::Serde(String::from("list element not u8")))?;
                    out.push(b);
                }
                visitor.visit_byte_buf(out)
            }
            other => Err(EtfError::Serde(format!("expected binary, got {other:?}"))),
        }
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        match self.0 {
            Term::Atom(s) if s == "nil" || s == "undefined" => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        match self.0 {
            Term::Atom(s) if s == "ok" || s == "nil" => visitor.visit_unit(),
            Term::Tuple(v) if v.is_empty() => visitor.visit_unit(),
            other => Err(EtfError::Serde(format!("expected unit (`ok`), got {other:?}"))),
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        let expected = to_snake_case(name);
        match self.0 {
            Term::Atom(s) if *s == expected || *s == name => visitor.visit_unit(),
            Term::Tuple(v) if v.len() == 1 && v[0].as_atom() == Some(expected.as_str()) => {
                visitor.visit_unit()
            }
            other => Err(EtfError::Serde(format!(
                "expected unit struct atom `{expected}`, got {other:?}"
            ))),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        match self.0 {
            Term::Nil => visitor.visit_seq(SliceSeqAccess { slice: &[] }),
            Term::List(elems) | Term::Tuple(elems) => {
                visitor.visit_seq(SliceSeqAccess { slice: elems })
            }
            Term::Binary(bytes) => visitor.visit_seq(BytesSeqAccess { bytes, idx: 0 }),
            other => Err(EtfError::Serde(format!("expected list/tuple, got {other:?}"))),
        }
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        match self.0 {
            Term::Tuple(elems) if elems.len() == len => {
                visitor.visit_seq(SliceSeqAccess { slice: elems })
            }
            Term::Tuple(elems) => Err(EtfError::Serde(format!(
                "expected tuple of length {len}, got {}",
                elems.len()
            ))),
            other => Err(EtfError::Serde(format!("expected tuple, got {other:?}"))),
        }
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        self.deserialize_tuple(len, visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        match self.0 {
            Term::Map(entries) => visitor.visit_map(EntriesMapAccess {
                entries,
                idx: 0,
                expect_val: false,
            }),
            other => Err(EtfError::Serde(format!("expected map, got {other:?}"))),
        }
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        match self.0 {
            Term::Map(entries) => visitor.visit_map(EntriesMapAccess {
                entries,
                idx: 0,
                expect_val: false,
            }),
            Term::Tuple(elems) if elems.len() == fields.len() => {
                visitor.visit_seq(SliceSeqAccess { slice: elems })
            }
            other => Err(EtfError::Serde(format!(
                "expected map or {}-tuple for struct, got {other:?}",
                fields.len()
            ))),
        }
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        visitor.visit_enum(TermEnumAccess {
            enum_name: name,
            variants,
            term: self.0,
        })
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        visitor.visit_unit()
    }
}

/// Positional tuple-args deserializer for `{tag, arg1, arg2, ...}` -> `struct Msg { arg1, arg2 }`.
struct TupleArgsDeserializer<'de>(&'de [Term]);

impl<'de> TupleArgsDeserializer<'de> {
    fn single_term(&self) -> Result<&'de Term, EtfError> {
        if self.0.len() == 1 {
            Ok(&self.0[0])
        } else {
            Err(EtfError::Serde(format!(
                "expected 1 positional arg, got {}",
                self.0.len()
            )))
        }
    }
}

impl<'de> de::Deserializer<'de> for TupleArgsDeserializer<'de> {
    type Error = EtfError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        if self.0.len() == 1 {
            TermDeserializer(&self.0[0]).deserialize_any(visitor)
        } else {
            visitor.visit_seq(SliceSeqAccess { slice: self.0 })
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_bool(visitor)
    }
    fn deserialize_i8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_i8(visitor)
    }
    fn deserialize_i16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_i16(visitor)
    }
    fn deserialize_i32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_i32(visitor)
    }
    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_i64(visitor)
    }
    fn deserialize_i128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_i128(visitor)
    }
    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_u8(visitor)
    }
    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_u16(visitor)
    }
    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_u32(visitor)
    }
    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_u64(visitor)
    }
    fn deserialize_u128<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_u128(visitor)
    }
    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_f32(visitor)
    }
    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_f64(visitor)
    }
    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_char(visitor)
    }
    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_str(visitor)
    }
    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_string(visitor)
    }
    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_bytes(visitor)
    }
    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_byte_buf(visitor)
    }
    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_option(visitor)
    }
    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        if self.0.len() == 1 {
            TermDeserializer(&self.0[0]).deserialize_seq(visitor)
        } else {
            visitor.visit_seq(SliceSeqAccess { slice: self.0 })
        }
    }
    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        if self.0.len() == len {
            visitor.visit_seq(SliceSeqAccess { slice: self.0 })
        } else if self.0.len() == 1 {
            TermDeserializer(&self.0[0]).deserialize_tuple(len, visitor)
        } else {
            Err(EtfError::Serde(format!(
                "expected {len} tuple element(s), got {}",
                self.0.len()
            )))
        }
    }
    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_map(visitor)
    }
    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_enum(name, variants, visitor)
    }
    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        TermDeserializer(self.single_term()?).deserialize_identifier(visitor)
    }
    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        visitor.visit_unit()
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, EtfError> {
        if self.0.is_empty() {
            visitor.visit_unit()
        } else {
            Err(EtfError::Serde(format!(
                "expected 0 args for unit message, got {}",
                self.0.len()
            )))
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        if self.0.len() == 1
            && fields.len() != 1
            && let Term::Map(entries) = &self.0[0]
        {
            return visitor.visit_map(EntriesMapAccess {
                entries,
                idx: 0,
                expect_val: false,
            });
        }
        if self.0.len() != fields.len() {
            return Err(EtfError::Serde(format!(
                "expected {} positional arg(s), got {}",
                fields.len(),
                self.0.len()
            )));
        }
        visitor.visit_seq(SliceSeqAccess { slice: self.0 })
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        if self.0.len() != len {
            return Err(EtfError::Serde(format!(
                "expected {len} positional arg(s), got {}",
                self.0.len()
            )));
        }
        visitor.visit_seq(SliceSeqAccess { slice: self.0 })
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        if self.0.len() != 1 {
            return Err(EtfError::Serde(format!(
                "expected 1 arg for newtype message, got {}",
                self.0.len()
            )));
        }
        visitor.visit_newtype_struct(TermDeserializer(&self.0[0]))
    }
}

struct SliceSeqAccess<'de> {
    slice: &'de [Term],
}

impl<'de> SeqAccess<'de> for SliceSeqAccess<'de> {
    type Error = EtfError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, EtfError> {
        let Some((first, rest)) = self.slice.split_first() else {
            return Ok(None);
        };
        self.slice = rest;
        seed.deserialize(TermDeserializer(first)).map(Some)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.slice.len())
    }
}

struct BytesSeqAccess<'de> {
    bytes: &'de [u8],
    idx: usize,
}

impl<'de> SeqAccess<'de> for BytesSeqAccess<'de> {
    type Error = EtfError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, EtfError> {
        let Some(&b) = self.bytes.get(self.idx) else {
            return Ok(None);
        };
        self.idx += 1;
        seed.deserialize(b.into_deserializer()).map(Some)
    }
}

struct EntriesMapAccess<'de> {
    entries: &'de [(Term, Term)],
    idx: usize,
    expect_val: bool,
}

impl<'de> MapAccess<'de> for EntriesMapAccess<'de> {
    type Error = EtfError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, EtfError> {
        if self.idx >= self.entries.len() {
            return Ok(None);
        }
        self.expect_val = true;
        seed.deserialize(TermDeserializer(&self.entries[self.idx].0))
            .map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, EtfError> {
        if !self.expect_val || self.idx >= self.entries.len() {
            return Err(EtfError::Serde(String::from("map value out of order")));
        }
        self.expect_val = false;
        let val = &self.entries[self.idx].1;
        self.idx += 1;
        seed.deserialize(TermDeserializer(val))
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.entries.len().saturating_sub(self.idx))
    }
}

struct TermEnumAccess<'de> {
    enum_name: &'static str,
    variants: &'static [&'static str],
    term: &'de Term,
}

impl TermEnumAccess<'_> {
    fn resolve_variant_name(&self, atom: &str) -> Result<&'static str, EtfError> {
        for &v in self.variants {
            if v == atom || canonical_variant_atom(self.enum_name, v) == atom {
                return Ok(v);
            }
        }
        Err(EtfError::Serde(format!(
            "unknown enum variant `{atom}` for `{}`",
            self.enum_name
        )))
    }
}

impl<'de> EnumAccess<'de> for TermEnumAccess<'de> {
    type Error = EtfError;
    type Variant = TermVariantAccess<'de>;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self::Variant), EtfError> {
        match self.term {
            Term::Atom(tag) => {
                let rust_name = self.resolve_variant_name(tag)?;
                let val = seed.deserialize(rust_name.into_deserializer())?;
                Ok((val, TermVariantAccess::Unit))
            }
            Term::Tuple(elems) if !elems.is_empty() => {
                let tag = elems[0].as_atom().ok_or_else(|| {
                    EtfError::Serde(String::from("tagged tuple enum must begin with an atom"))
                })?;
                let rust_name = self.resolve_variant_name(tag)?;
                let val = seed.deserialize(rust_name.into_deserializer())?;
                Ok((val, TermVariantAccess::Tuple(&elems[1..])))
            }
            other => Err(EtfError::Serde(format!(
                "expected atom or tagged tuple for enum `{}`, got {other:?}",
                self.enum_name
            ))),
        }
    }
}

enum TermVariantAccess<'de> {
    Unit,
    Tuple(&'de [Term]),
}

impl<'de> VariantAccess<'de> for TermVariantAccess<'de> {
    type Error = EtfError;

    fn unit_variant(self) -> Result<(), EtfError> {
        match self {
            Self::Unit | Self::Tuple([]) => Ok(()),
            Self::Tuple(args) => Err(EtfError::Serde(format!(
                "expected unit variant, got {} extra tuple element(s)",
                args.len()
            ))),
        }
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, EtfError> {
        match self {
            Self::Tuple([single]) => seed.deserialize(TermDeserializer(single)),
            Self::Tuple(args) => Err(EtfError::Serde(format!(
                "expected 1 payload term in newtype variant, got {}",
                args.len()
            ))),
            Self::Unit => Err(EtfError::Serde(String::from(
                "expected tagged tuple for newtype variant, got bare atom",
            ))),
        }
    }

    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, EtfError> {
        match self {
            Self::Tuple(args) if args.len() == len => {
                visitor.visit_seq(SliceSeqAccess { slice: args })
            }
            Self::Tuple(args) => Err(EtfError::Serde(format!(
                "expected {len} elements in tuple variant, got {}",
                args.len()
            ))),
            Self::Unit => Err(EtfError::Serde(String::from(
                "expected tagged tuple for tuple variant, got bare atom",
            ))),
        }
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, EtfError> {
        match self {
            Self::Tuple([Term::Map(entries)]) => visitor.visit_map(EntriesMapAccess {
                entries,
                idx: 0,
                expect_val: false,
            }),
            Self::Tuple(args) if args.len() == fields.len() => {
                visitor.visit_seq(SliceSeqAccess { slice: args })
            }
            Self::Tuple(args) => Err(EtfError::Serde(format!(
                "expected map or {} positional fields in struct variant, got {}",
                fields.len(),
                args.len()
            ))),
            Self::Unit => Err(EtfError::Serde(String::from(
                "expected tagged tuple for struct variant, got bare atom",
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct NoLiquidity;

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct PlaceBid {
        price: u64,
        qty: u64,
    }

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    enum OrderEvent {
        Filled(u64, u64),
        Rejected(NoLiquidity),
        Cancelled,
        Summary { total: u64, symbol: String },
    }

    #[test]
    fn serde_etf_idiomatic_erlang_mapping() {
        // Result<u64, NoLiquidity> <-> {ok, 1} / {error, no_liquidity}
        let ok_res: Result<u64, NoLiquidity> = Ok(1);
        let ok_term = to_term(&ok_res).unwrap();
        assert_eq!(ok_term, Term::Tuple(vec![Term::atom("ok"), Term::FixInt(1)]));
        assert_eq!(from_term::<Result<u64, NoLiquidity>>(&ok_term).unwrap(), Ok(1));

        let err_res: Result<u64, NoLiquidity> = Err(NoLiquidity);
        let err_term = to_term(&err_res).unwrap();
        assert_eq!(
            err_term,
            Term::Tuple(vec![Term::atom("error"), Term::atom("no_liquidity")])
        );
        assert_eq!(
            from_term::<Result<u64, NoLiquidity>>(&err_term).unwrap(),
            Err(NoLiquidity)
        );

        // Tagged tuple `{place_bid, 65000, 2}` <-> `PlaceBid { price: 65000, qty: 2 }`!
        let bid = PlaceBid { price: 65_000, qty: 2 };
        let tagged = to_tagged_tuple("place_bid", &bid).unwrap();
        assert_eq!(
            tagged,
            Term::Tuple(vec![
                Term::atom("place_bid"),
                Term::FixInt(65_000),
                Term::FixInt(2)
            ])
        );
        let elems = tagged.as_tuple().unwrap();
        assert_eq!(from_tuple_args::<PlaceBid>(&elems[1..]).unwrap(), bid);

        // Enum variants: tuple, newtype, unit, struct.
        let events = vec![
            OrderEvent::Filled(100, 5),
            OrderEvent::Rejected(NoLiquidity),
            OrderEvent::Cancelled,
            OrderEvent::Summary {
                total: 500,
                symbol: String::from("BTC"),
            },
        ];
        for ev in events {
            let t = to_term(&ev).unwrap();
            assert_eq!(from_term::<OrderEvent>(&t).unwrap(), ev);
        }

        // Option<u64>: None <-> nil / undefined.
        assert_eq!(to_term(&Option::<u64>::None).unwrap(), Term::atom("nil"));
        assert_eq!(from_term::<Option<u64>>(&Term::atom("undefined")).unwrap(), None);
        assert_eq!(from_term::<Option<u64>>(&Term::FixInt(9)).unwrap(), Some(9));
    }
}
