use std::{
    borrow::Borrow,
    collections::HashSet,
    fmt,
    hash::{Hash, Hasher},
    str::FromStr,
};

use anyhow::{Context, Result, anyhow};
use bitflags::bitflags;
use redis::aio::ConnectionLike;

mod keys;
pub use keys::{KeyError, Keys};

#[derive(Debug, Clone)]
pub struct Metadata {
    pub name: String,
    pub arity: i64,
    subcommands: Lookup,
    pub flags: Flags,
    pub categories: Categories,
    pub first_key: i64,
    pub last_key: i64,
    pub step_count: i64,
    pub key_specs: Vec<KeySpec>,
}

/// Bytes compared and hashed ASCII case-insensitively, so command names can
/// be looked up directly from MONITOR bytes without allocating.
#[repr(transparent)]
struct CiBytes([u8]);

#[derive(Debug, Clone)]
pub struct Lookup(HashSet<Metadata>);

#[derive(Debug, Clone)]
pub struct KeySpec {
    flags: KeySpecFlags,
    begin_search: BeginSearch,
    find_keys: FindKeys,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BeginSearch {
    Index { index: i64 },
    Keyword { keyword: String, start_from: i64 },
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FindKeys {
    Range {
        last_key: i64,
        key_step: i64,
        limit: i64,
    },
    Keynum {
        keynum_idx: i64,
        first_key: i64,
        key_step: i64,
    },
    Unknown,
}

#[derive(Clone, Copy, Default)]
pub struct Filter {
    pub flags: Option<Flags>,
    pub categories: Option<Categories>,
}

impl CiBytes {
    #[inline]
    const fn new(bytes: &[u8]) -> &Self {
        // SAFETY: `CiBytes` is `#[repr(transparent)]` over `[u8]`, so the
        // pointer cast preserves layout, metadata, and lifetime.
        unsafe { &*(std::ptr::from_ref::<[u8]>(bytes) as *const Self) }
    }
}

impl PartialEq for CiBytes {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_ignore_ascii_case(&other.0)
    }
}

impl Eq for CiBytes {}

impl Hash for CiBytes {
    /// Hash lowercased bytes in chunks rather than one byte per call.
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        let mut buf = [0u8; 32];
        for chunk in self.0.chunks(buf.len()) {
            let lower = &mut buf[..chunk.len()];
            lower.copy_from_slice(chunk);
            lower.make_ascii_lowercase();
            state.write(lower);
        }
        state.write_usize(self.0.len());
    }
}

impl Borrow<CiBytes> for Metadata {
    #[inline]
    fn borrow(&self) -> &CiBytes {
        CiBytes::new(self.name.as_bytes())
    }
}

impl PartialEq for Metadata {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.name.eq_ignore_ascii_case(&other.name)
    }
}

impl Eq for Metadata {}

impl Hash for Metadata {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        CiBytes::new(self.name.as_bytes()).hash(state);
    }
}

bitflags! {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct Flags: u32 {
        const ADMIN              = 1 << 0;
        const ALLOW_BUSY         = 1 << 1;
        const ASKING             = 1 << 2;
        const BLOCKING           = 1 << 3;
        const DENYOOM            = 1 << 4;
        const FAST               = 1 << 5;
        const LOADING            = 1 << 6;
        const MODULE             = 1 << 7;
        const MOVABLEKEYS        = 1 << 8;
        const NO_ASYNC_LOADING   = 1 << 9;
        const NO_AUTH            = 1 << 10;
        const NO_MANDATORY_KEYS  = 1 << 11;
        const NO_MULTI           = 1 << 12;
        const NOSCRIPT           = 1 << 13;
        const PUBSUB             = 1 << 14;
        const READONLY           = 1 << 15;
        const SKIP_MONITOR       = 1 << 16;
        const SKIP_SLOWLOG       = 1 << 17;
        const STALE              = 1 << 18;
        const WRITE              = 1 << 19;
    }
}

bitflags! {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct KeySpecFlags: u16 {
        const RW             = 1 << 0;
        const RO             = 1 << 1;
        const OW             = 1 << 2;
        const RM             = 1 << 3;
        const ACCESS         = 1 << 4;
        const INSERT         = 1 << 5;
        const UPDATE         = 1 << 6;
        const DELETE         = 1 << 7;
        const INCOMPLETE     = 1 << 8;
        const NOT_KEY        = 1 << 9;
        const VARIABLE_FLAGS = 1 << 10;
    }
}

bitflags! {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
    pub struct Categories: u32 {
        const ADMIN       = 1 << 0;
        const BITMAP      = 1 << 1;
        const BLOCKING    = 1 << 2;
        const CONNECTION  = 1 << 3;
        const DANGEROUS   = 1 << 4;
        const FAST        = 1 << 5;
        const GEO         = 1 << 6;
        const HASH        = 1 << 7;
        const HYPERLOGLOG = 1 << 8;
        const KEYSPACE    = 1 << 9;
        const LIST        = 1 << 10;
        const PUBSUB      = 1 << 11;
        const READ        = 1 << 12;
        const SCRIPTING   = 1 << 13;
        const SET         = 1 << 14;
        const SLOW        = 1 << 15;
        const SORTEDSET   = 1 << 16;
        const STREAM      = 1 << 17;
        const STRING      = 1 << 18;
        const TRANSACTION = 1 << 19;
        const WRITE       = 1 << 20;
    }
}

/// Server spellings, canonical name first; later entries are aliases.
const FLAG_NAMES: &[(&str, Flags)] = &[
    ("admin", Flags::ADMIN),
    ("allow_busy", Flags::ALLOW_BUSY),
    ("asking", Flags::ASKING),
    ("blocking", Flags::BLOCKING),
    ("denyoom", Flags::DENYOOM),
    ("fast", Flags::FAST),
    ("loading", Flags::LOADING),
    ("module", Flags::MODULE),
    ("movablekeys", Flags::MOVABLEKEYS),
    ("no_async_loading", Flags::NO_ASYNC_LOADING),
    ("no_auth", Flags::NO_AUTH),
    ("no_mandatory_keys", Flags::NO_MANDATORY_KEYS),
    ("no_multi", Flags::NO_MULTI),
    ("noscript", Flags::NOSCRIPT),
    ("pubsub", Flags::PUBSUB),
    ("readonly", Flags::READONLY),
    ("skip_monitor", Flags::SKIP_MONITOR),
    ("skip_slowlog", Flags::SKIP_SLOWLOG),
    ("stale", Flags::STALE),
    ("write", Flags::WRITE),
    ("ro", Flags::READONLY),
    ("wo", Flags::WRITE),
];

const KEY_SPEC_FLAG_NAMES: &[(&str, KeySpecFlags)] = &[
    ("rw", KeySpecFlags::RW),
    ("ro", KeySpecFlags::RO),
    ("ow", KeySpecFlags::OW),
    ("rm", KeySpecFlags::RM),
    ("access", KeySpecFlags::ACCESS),
    ("insert", KeySpecFlags::INSERT),
    ("update", KeySpecFlags::UPDATE),
    ("delete", KeySpecFlags::DELETE),
    ("incomplete", KeySpecFlags::INCOMPLETE),
    ("not_key", KeySpecFlags::NOT_KEY),
    ("variable_flags", KeySpecFlags::VARIABLE_FLAGS),
];

const CATEGORY_NAMES: &[(&str, Categories)] = &[
    ("@admin", Categories::ADMIN),
    ("@bitmap", Categories::BITMAP),
    ("@blocking", Categories::BLOCKING),
    ("@connection", Categories::CONNECTION),
    ("@dangerous", Categories::DANGEROUS),
    ("@fast", Categories::FAST),
    ("@geo", Categories::GEO),
    ("@hash", Categories::HASH),
    ("@hyperloglog", Categories::HYPERLOGLOG),
    ("@keyspace", Categories::KEYSPACE),
    ("@list", Categories::LIST),
    ("@pubsub", Categories::PUBSUB),
    ("@read", Categories::READ),
    ("@scripting", Categories::SCRIPTING),
    ("@set", Categories::SET),
    ("@slow", Categories::SLOW),
    ("@sortedset", Categories::SORTEDSET),
    ("@stream", Categories::STREAM),
    ("@string", Categories::STRING),
    ("@transaction", Categories::TRANSACTION),
    ("@write", Categories::WRITE),
];

/// Case-insensitive name lookup in a name table.
fn lookup_name<T: Copy>(table: &[(&str, T)], name: &str) -> Option<T> {
    let name = name.trim();
    table
        .iter()
        .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
        .map(|&(_, value)| value)
}

/// Canonical names of the bits set in `value`, in table order.
fn names_of<T: bitflags::Flags + Copy>(
    table: &'static [(&'static str, T)],
    value: T,
) -> impl Iterator<Item = &'static str> {
    let mut seen = T::empty();
    table.iter().filter_map(move |&(name, bit)| {
        let fresh = value.contains(bit) && !seen.contains(bit);
        seen.insert(bit);
        fresh.then_some(name)
    })
}

fn write_names(
    f: &mut fmt::Formatter<'_>,
    names: impl Iterator<Item = &'static str>,
) -> fmt::Result {
    for (i, name) in names.enumerate() {
        if i > 0 {
            f.write_str(",")?;
        }
        f.write_str(name)?;
    }
    Ok(())
}

impl FromStr for Flags {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        lookup_name(FLAG_NAMES, s).ok_or(())
    }
}

impl FromStr for KeySpecFlags {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        lookup_name(KEY_SPEC_FLAG_NAMES, s).ok_or(())
    }
}

impl FromStr for Categories {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        lookup_name(CATEGORY_NAMES, s).ok_or(())
    }
}

impl Flags {
    pub fn names(self) -> impl Iterator<Item = &'static str> {
        names_of(FLAG_NAMES, self)
    }
}

impl Categories {
    pub fn names(self) -> impl Iterator<Item = &'static str> {
        names_of(CATEGORY_NAMES, self)
    }
}

impl fmt::Display for Flags {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_names(f, self.names())
    }
}

impl fmt::Display for Categories {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_names(f, self.names())
    }
}

impl Filter {
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.flags.is_none() && self.categories.is_none()
    }

    #[inline]
    #[must_use]
    pub const fn matches(self, f: Flags, c: Categories) -> bool {
        if let Some(req_flags) = self.flags
            && !f.contains(req_flags)
        {
            return false;
        }

        if let Some(req_cats) = self.categories
            && !c.contains(req_cats)
        {
            return false;
        }

        true
    }
}

/// Union of the recognized names; unknown names are ignored so newer servers
/// remain usable.
fn parse_mask<T>(names: &[redis::Value]) -> T
where
    T: bitflags::Flags + FromStr<Err = ()>,
{
    names
        .iter()
        .filter_map(|v| value_to_str(v)?.parse::<T>().ok())
        .fold(T::empty(), T::union)
}

fn value_to_str(value: &redis::Value) -> Option<&str> {
    match value {
        redis::Value::SimpleString(s) => Some(s.as_str()),
        redis::Value::BulkString(bytes) => std::str::from_utf8(bytes).ok(),
        _ => None,
    }
}

fn value_to_i64(value: &redis::Value) -> Option<i64> {
    match value {
        redis::Value::Int(x) => Some(*x),
        _ => value_to_str(value)?.parse().ok(),
    }
}

fn value_as_sequence(value: &redis::Value) -> Option<&[redis::Value]> {
    match value {
        redis::Value::Array(values) | redis::Value::Set(values) => Some(values),
        _ => None,
    }
}

/// Find a map entry by case-insensitive name. RESP2 represents maps as
/// alternating key/value arrays; RESP3 uses maps.
fn lookup_field<'a>(
    value: &'a redis::Value,
    key: &str,
) -> Option<&'a redis::Value> {
    let matches = |name: &redis::Value| {
        value_to_str(name).is_some_and(|name| name.eq_ignore_ascii_case(key))
    };
    match value {
        redis::Value::Array(arr) => arr
            .as_chunks::<2>()
            .0
            .iter()
            .find_map(|[name, value]| matches(name).then_some(value)),
        redis::Value::Map(pairs) => pairs
            .iter()
            .find_map(|(name, value)| matches(name).then_some(value)),
        _ => None,
    }
}

/// The lowercased `type` and the `spec` map of a key-spec search step.
fn typed_spec(value: &redis::Value) -> Option<(String, &redis::Value)> {
    let ty = value_to_str(lookup_field(value, "type")?)?;
    Some((ty.to_ascii_lowercase(), lookup_field(value, "spec")?))
}

fn int_field(spec: &redis::Value, key: &str) -> Option<i64> {
    value_to_i64(lookup_field(spec, key)?)
}

impl KeySpec {
    /// A spec that cannot be resolved, making key discovery fail explicitly.
    const UNKNOWN: Self = Self {
        flags: KeySpecFlags::empty(),
        begin_search: BeginSearch::Unknown,
        find_keys: FindKeys::Unknown,
    };

    fn parse_all(value: Option<&redis::Value>) -> Vec<Self> {
        value.map_or_else(Vec::new, |value| {
            value_as_sequence(value).map_or_else(
                // Never drop an unrecognized spec: that would claim
                // completeness.
                || vec![Self::UNKNOWN],
                |specs| specs.iter().map(Self::parse).collect(),
            )
        })
    }

    fn parse(value: &redis::Value) -> Self {
        let Some(flags) = lookup_field(value, "flags")
            .and_then(value_as_sequence)
            .filter(|flags| flags.iter().all(|v| value_to_str(v).is_some()))
        else {
            return Self::UNKNOWN;
        };
        Self {
            flags: parse_mask(flags),
            begin_search: lookup_field(value, "begin_search")
                .and_then(BeginSearch::parse)
                .unwrap_or(BeginSearch::Unknown),
            find_keys: lookup_field(value, "find_keys")
                .and_then(FindKeys::parse)
                .unwrap_or(FindKeys::Unknown),
        }
    }
}

impl BeginSearch {
    fn parse(value: &redis::Value) -> Option<Self> {
        let (ty, spec) = typed_spec(value)?;
        match ty.as_str() {
            "index" => Some(Self::Index {
                index: int_field(spec, "index")?,
            }),
            "keyword" => Some(Self::Keyword {
                keyword: value_to_str(lookup_field(spec, "keyword")?)?.into(),
                start_from: int_field(spec, "startfrom")?,
            }),
            _ => None,
        }
    }
}

impl FindKeys {
    fn parse(value: &redis::Value) -> Option<Self> {
        let (ty, spec) = typed_spec(value)?;
        match ty.as_str() {
            "range" => Some(Self::Range {
                last_key: int_field(spec, "lastkey")?,
                key_step: int_field(spec, "keystep")?,
                limit: int_field(spec, "limit")?,
            }),
            "keynum" => Some(Self::Keynum {
                keynum_idx: int_field(spec, "keynumidx")?,
                first_key: int_field(spec, "firstkey")?,
                key_step: int_field(spec, "keystep")?,
            }),
            _ => None,
        }
    }
}

impl Metadata {
    /// Parse one `COMMAND` row, or `None` if it is malformed.
    fn parse(row: &redis::Value) -> Option<Self> {
        let [
            name,
            arity,
            flags,
            first_key,
            last_key,
            step_count,
            rest @ ..,
        ] = value_as_sequence(row)?
        else {
            return None;
        };
        let int = |value: &redis::Value| match value {
            redis::Value::Int(n) => Some(*n),
            _ => None,
        };
        let subcommands = match rest.get(3) {
            None => Lookup(HashSet::new()),
            Some(rows) => {
                let rows = value_as_sequence(rows)?.iter();
                Lookup(rows.map(Self::parse_subcommand).collect::<Option<_>>()?)
            }
        };

        Some(Self {
            name: value_to_str(name)?.to_owned(),
            arity: int(arity)?,
            subcommands,
            flags: parse_mask(value_as_sequence(flags)?),
            categories: rest
                .first()
                .and_then(value_as_sequence)
                .map_or(Categories::empty(), parse_mask),
            first_key: int(first_key)?,
            last_key: int(last_key)?,
            step_count: int(step_count)?,
            // rest[1] holds command tips, which are not used.
            key_specs: KeySpec::parse_all(rest.get(2)),
        })
    }

    /// Subcommands are named `container|subcommand`; keep the last part,
    /// which is how they appear as arguments.
    fn parse_subcommand(row: &redis::Value) -> Option<Self> {
        let mut metadata = Self::parse(row)?;
        if let Some(separator) = metadata.name.rfind('|') {
            metadata.name.drain(..=separator);
        }
        Some(metadata)
    }
}

impl Lookup {
    /// Fetch the server command table.
    ///
    /// # Errors
    /// Returns the underlying connection/query error or invalid metadata error.
    pub async fn load(con: &mut impl ConnectionLike) -> Result<Self> {
        let reply: redis::Value = redis::cmd("COMMAND")
            .query_async(con)
            .await
            .context("Failed to execute COMMAND command")?;
        Self::from_reply(&reply)
    }

    /// Parse a COMMAND reply, including nested subcommands and legacy rows.
    ///
    /// # Errors
    /// Returns an error for malformed command rows, including subcommands.
    pub fn from_reply(reply: &redis::Value) -> Result<Self> {
        value_as_sequence(reply)
            .ok_or_else(|| anyhow!("COMMAND reply is not an array"))?
            .iter()
            .enumerate()
            .map(|(index, row)| {
                Metadata::parse(row).ok_or_else(|| {
                    anyhow!("Invalid COMMAND metadata at row {index}")
                })
            })
            .collect::<Result<_>>()
            .map(Self)
    }

    #[inline]
    #[must_use]
    pub fn get(&self, cmd: &str) -> Option<&Metadata> {
        self.get_bytes(cmd.as_bytes())
    }

    /// Look up a command name, ignoring ASCII case.
    #[inline]
    #[must_use]
    pub fn get_bytes(&self, cmd: &[u8]) -> Option<&Metadata> {
        self.0.get(CiBytes::new(cmd))
    }

    #[inline]
    #[must_use]
    pub fn matches_bytes_or(
        &self,
        cmd: &[u8],
        filt: Filter,
        unknown: bool,
    ) -> bool {
        self.get_bytes(cmd)
            .map_or(unknown, |m| filt.matches(m.flags, m.categories))
    }
}

impl fmt::Debug for Filter {
    fn fmt(&self, fm: &mut fmt::Formatter<'_>) -> fmt::Result {
        let flags = self
            .flags
            .map_or_else(|| "<none>".into(), |f| f.to_string());
        let cats = self
            .categories
            .map_or_else(|| "<none>".into(), |c| c.to_string());

        fm.debug_struct("CmdFilter")
            .field("flags", &flags)
            .field("categories", &cats)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::{Categories, Flags, KeySpecFlags, Lookup};

    #[test]
    fn names_parse_case_insensitively_and_display_canonically() {
        assert_eq!("RO".parse(), Ok(Flags::READONLY));
        assert_eq!(" Write ".parse(), Ok(Flags::WRITE));
        assert_eq!("@Hash".parse(), Ok(Categories::HASH));
        assert_eq!("not_key".parse(), Ok(KeySpecFlags::NOT_KEY));
        assert_eq!("wrtie".parse::<Flags>(), Err(()));
        // Table order, without aliases, regardless of how flags were named.
        assert_eq!(
            (Flags::WRITE | Flags::READONLY | Flags::ADMIN).to_string(),
            "admin,readonly,write"
        );
        assert_eq!(
            (Categories::WRITE | Categories::HASH).to_string(),
            "@hash,@write"
        );
    }

    #[test]
    fn lookup_ignores_ascii_case_for_bytes() {
        let lookup = Lookup::from_reply(&redis::Value::Array(vec![
            redis::Value::Array(vec![
                redis::Value::BulkString(b"get".to_vec()),
                redis::Value::Int(2),
                redis::Value::Array(vec![]),
                redis::Value::Int(1),
                redis::Value::Int(1),
                redis::Value::Int(1),
            ]),
        ]))
        .unwrap();
        for name in [b"get".as_slice(), b"GET", b"gEt"] {
            assert_eq!(lookup.get_bytes(name).unwrap().name, "get");
        }
        assert!(lookup.get_bytes(b"ge").is_none());
        assert!(lookup.get_bytes(b"get\xff").is_none());
    }
}
