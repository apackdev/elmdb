//! Schemas and query specs read strictly: a key nobody reads is an error that names the key, where it is, and the key it
//! was probably meant to be. A misspelled option would otherwise be dropped, and `{ uniqe: true }` would declare an index
//! that is not unique.
//!
//! The protocol types refuse unknown keys themselves (`deny_unknown_fields`). What is here says where the mistake is:
//! serde reads a tagged enum through a buffer and loses the path, so a value that fails is read again part by part, down
//! to the innermost part that fails on its own.

use serde::Deserializer;
use serde_json::Value;

use crate::protocol::*;

/// Reads a schema object. A mistake in it is `INVALID_SCHEMA`, with the path of the part that is wrong.
pub fn parse_schema(value: &Value) -> Result<Schema> {
    // serde reads a struct from an array as well, and would take `[]` for a schema that declares nothing.
    if !value.is_object() {
        return Err(ElmdbError::new(ErrorCode::InvalidSchema, "invalid schema: expected an object"));
    }
    Schema::deserialize(value).map_err(|error| {
        let (path, problem) = locate(schema(value, ""), &error);
        ElmdbError::new(ErrorCode::InvalidSchema, problem.message("schema")).with_path(path)
    })
}

/// Reads a query spec object. A mistake in it is `INVALID_ARGUMENT`, with the path of the part that is wrong.
pub fn parse_query_spec(value: &Value) -> Result<QuerySpec> {
    if !value.is_object() {
        return Err(ElmdbError::new(ErrorCode::InvalidArgument, "invalid query spec: expected an object"));
    }
    QuerySpec::deserialize(value).map_err(|error| {
        let (path, problem) = locate(query(value, ""), &error);
        ElmdbError::new(ErrorCode::InvalidArgument, problem.message("query spec")).with_path(path)
    })
}

/// The error for a key that is not one of `known`, in an object called `owner`
pub fn unknown_key<'a>(key: &str, owner: &str, known: impl IntoIterator<Item = &'a str>) -> ElmdbError {
    let known: Vec<&str> = known.into_iter().collect();
    ElmdbError::new(ErrorCode::InvalidArgument, format!("unknown key '{key}' in {owner}{}", hint(key, &known)))
        .with_path(key)
}

/// `deserialize_with` for a variant without fields of a tagged enum, whose other keys serde ignores even under
/// `deny_unknown_fields`
pub(in crate::protocol) fn no_other_keys<'de, D: Deserializer<'de>>(rest: D) -> std::result::Result<(), D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Nothing {}
    Nothing::deserialize(rest).map(|Nothing {}| ())
}

/// `flatten` turns `deny_unknown_fields` off, so the two keys every field has are taken out by hand and the type's own
/// keys are read strictly from what is left.
impl<'de> Deserialize<'de> for FieldDefinition {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        use serde::de::Error;

        let mut rest = serde_json::Map::<String, Value>::deserialize(deserializer)?;
        let mut flag = |key: &str| match rest.shift_remove(key) {
            None => Ok(false),
            Some(value) => bool::deserialize(value).map_err(|error| D::Error::custom(format!("`{key}`: {error}"))),
        };
        let (optional, nullable) = (flag("optional")?, flag("nullable")?);
        let kind = FieldSpec::deserialize(Value::Object(rest)).map_err(D::Error::custom)?;
        Ok(Self { kind, optional, nullable })
    }
}

/// What to use instead of a key that is not a misspelling: one people reach for, or one an elmdb 1 schema has. Each part
/// of a schema passes its own.
type Replaced = &'static [(&'static str, &'static str)];

const SCHEMA_REPLACED: Replaced = &[
    ("collation", "each order index has its own, in \"locale\""),
    (
        "ranks",
        "a type declares its rank index: \"indexes\": { \"rank\": { \"kind\": \"rank\", \"relations\": [\"cites\"] } }",
    ),
];

const RELATION_REPLACED: Replaced = &[
    (
        "key",
        "info fields do not tell links apart: a manyToMany relation keeps every link made between two entities, and \
         unlink removes them all",
    ),
    ("from", "a relation's types are its endpoints: \"endpoints\": [{ \"source\": \"A\", \"target\": \"B\" }]"),
    ("to", "a relation's types are its endpoints: \"endpoints\": [{ \"source\": \"A\", \"target\": \"B\" }]"),
];

const INDEX_REPLACED: Replaced = &[
    ("from", "a vector index names the fields it embeds in \"fields\""),
    ("metric", "a vector index always measures cosine distance, so leave it out"),
    ("precision", "use \"quantization\": \"sq8\" (the default), \"sq4\", \"f16\" or \"f32\""),
];

/// What is wrong with one part of an object
enum Problem {
    UnknownKey { key: String, place: String, known: Vec<String>, instead: Option<&'static str> },
    Other { place: String, error: String },
}

impl Problem {
    /// `extra` are the keys the part takes beyond the ones serde lists
    fn new(place: &str, error: &serde_json::Error, extra: &[&str], replaced: Replaced) -> (String, Self) {
        let error = error.to_string();
        // serde says which key it was only in its message. Were the wording to change, the message is passed on as it is.
        let Some((key, expected)) = error.strip_prefix("unknown field `").and_then(|rest| rest.split_once("`, "))
        else {
            return (place.to_owned(), Self::Other { place: place.to_owned(), error });
        };
        let known = expected.split('`').skip(1).step_by(2).chain(extra.iter().copied()).map(str::to_owned).collect();
        let instead = replaced.iter().find(|(old, _)| *old == key).map(|(_, instead)| *instead);
        (join(place, key), Self::UnknownKey { key: key.to_owned(), place: place.to_owned(), known, instead })
    }

    fn message(&self, whole: &str) -> String {
        match self {
            Self::UnknownKey { key, place, known, instead } => {
                let known: Vec<&str> = known.iter().map(String::as_str).collect();
                let place = if place.is_empty() { format!("the {whole}") } else { place.clone() };
                let hint = instead.map_or_else(|| hint(key, &known), |instead| format!(": {instead}"));
                format!("unknown key '{key}' in {place}{hint}")
            }
            Self::Other { place, error } if place.is_empty() => format!("invalid {whole}: {error}"),
            Self::Other { place, error } => format!("invalid {whole} at {place}: {error}"),
        }
    }
}

type Located = std::result::Result<(), (String, Problem)>;

/// The innermost mistake found, or the whole value's own when its parts are right on their own
fn locate(found: Located, whole: &serde_json::Error) -> (String, Problem) {
    found.err().unwrap_or_else(|| Problem::new("", whole, &[], &[]))
}

/// Reads `value` as `T`. When that fails, `parts` looks for the mistake further in, and failing that it is here.
fn part<T: for<'de> Deserialize<'de>>(value: &Value, place: &str, parts: impl FnOnce() -> Located) -> Located {
    part_with::<T>(value, place, &[], &[], parts)
}

/// `part`, for one that takes keys serde does not list (`extra`) or has keys to answer with what replaced them
fn part_with<T: for<'de> Deserialize<'de>>(
    value: &Value,
    place: &str,
    extra: &[&str],
    replaced: Replaced,
    parts: impl FnOnce() -> Located,
) -> Located {
    let Err(error) = T::deserialize(value) else { return Ok(()) };
    parts()?;
    Err(Problem::new(place, &error, extra, replaced))
}

fn join(place: &str, key: &str) -> String {
    if place.is_empty() { key.to_owned() } else { format!("{place}.{key}") }
}

fn child(value: &Value, key: &str, place: &str, read: impl FnOnce(&Value, &str) -> Located) -> Located {
    value.get(key).map_or(Ok(()), |inner| read(inner, &join(place, key)))
}

fn each(value: &Value, key: &str, place: &str, read: impl Fn(&Value, &str) -> Located) -> Located {
    let place = join(place, key);
    match value.get(key) {
        Some(Value::Object(entries)) => entries.iter().try_for_each(|(name, inner)| read(inner, &join(&place, name))),
        Some(Value::Array(items)) => {
            items.iter().enumerate().try_for_each(|(i, inner)| read(inner, &format!("{place}[{i}]")))
        }
        _ => Ok(()),
    }
}

fn schema(value: &Value, place: &str) -> Located {
    part_with::<Schema>(value, place, &[], SCHEMA_REPLACED, || {
        each(value, "types", place, |value, place| {
            part::<TypeDefinition>(value, place, || {
                each(value, "fields", place, |value, place| {
                    part_with::<FieldDefinition>(value, place, &["optional", "nullable"], &[], || {
                        child(value, "of", place, field_type)
                    })
                })?;
                each(value, "indexes", place, |value, place| {
                    part_with::<IndexDefinition>(value, place, &[], INDEX_REPLACED, || Ok(()))
                })
            })
        })?;
        each(value, "relations", place, |value, place| {
            part_with::<RelationDefinition>(value, place, &[], RELATION_REPLACED, || {
                each(value, "endpoints", place, |value, place| part::<RelationEndpoint>(value, place, || Ok(())))
            })
        })
    })
}

fn field_type(value: &Value, place: &str) -> Located {
    part::<FieldSpec>(value, place, || child(value, "of", place, field_type))
}

fn query(value: &Value, place: &str) -> Located {
    part::<QuerySpec>(value, place, || {
        child(value, "source", place, |value, place| part::<QuerySource>(value, place, || Ok(())))?;
        each(value, "steps", place, |value, place| {
            part::<QueryStep>(value, place, || {
                child(value, "expr", place, filter)?;
                child(value, "spec", place, score)
            })
        })?;
        child(value, "terminal", place, |value, place| part::<QueryTerminal>(value, place, || Ok(())))
    })
}

fn filter(value: &Value, place: &str) -> Located {
    part::<QueryFilter>(value, place, || {
        each(value, "filters", place, filter)?;
        child(value, "filter", place, filter)
    })
}

fn score(value: &Value, place: &str) -> Located {
    part::<QueryScore>(value, place, || {
        each(value, "inputs", place, |input, place| {
            input.get(0).map_or(Ok(()), |inner| score(inner, &format!("{place}[0]")))
        })
    })
}

/// `: did you mean 'unique'?` when a known key is close, else the known keys
fn hint(key: &str, known: &[&str]) -> String {
    let lower = key.to_lowercase();
    let near = known.iter().map(|name| (edits(&lower, &name.to_lowercase()), name)).min_by_key(|(edits, _)| *edits);
    match near {
        Some((edits, name)) if edits <= (lower.chars().count() / 3).max(1) => format!(": did you mean '{name}'?"),
        _ if known.is_empty() => String::new(),
        _ => format!(" (known keys: {})", known.join(", ")),
    }
}

/// How many characters to add, drop, change or swap with their neighbour to turn `a` into `b`
fn edits(a: &str, b: &str) -> usize {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let mut rows = vec![vec![0; b.len() + 1]; a.len() + 1];
    for (i, row) in rows.iter_mut().enumerate() {
        row[0] = i;
    }
    rows[0] = (0..=b.len()).collect();
    for i in 1..=a.len() {
        for j in 1..=b.len() {
            let changed = rows[i - 1][j - 1] + usize::from(a[i - 1] != b[j - 1]);
            let mut least = changed.min(rows[i - 1][j] + 1).min(rows[i][j - 1] + 1);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                least = least.min(rows[i - 2][j - 2] + 1);
            }
            rows[i][j] = least;
        }
    }
    rows[a.len()][b.len()]
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn schema_error(value: Value) -> (String, String) {
        let error = parse_schema(&value).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSchema);
        (error.path.unwrap(), error.message)
    }

    fn query_error(value: Value) -> (String, String) {
        let error = parse_query_spec(&value).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        (error.path.unwrap(), error.message)
    }

    fn is(path: &str, message: &str) -> (String, String) {
        (path.to_owned(), message.to_owned())
    }

    #[test]
    fn a_misspelled_schema_key_is_refused_with_its_path_and_the_key_it_was_meant_to_be() {
        let field = |field: Value| json!({ "types": { "User": { "fields": { "email": field } } } });
        let index = |index: Value| json!({ "types": { "User": { "indexes": { "byEmail": index } } } });

        assert_eq!(
            schema_error(index(json!({ "kind": "value", "fields": ["email"], "uniqe": true }))),
            is(
                "types.User.indexes.byEmail.uniqe",
                "unknown key 'uniqe' in types.User.indexes.byEmail: did you mean 'unique'?"
            )
        );
        // A type without keys of its own, one with keys, and one nested in a list.
        for (spec, path, meant) in [
            (json!({ "type": "string", "optionl": true }), "optionl", "optional"),
            (json!({ "type": "ref", "to": ["User"], "nulable": true }), "nulable", "nullable"),
            (json!({ "type": "ref", "to": ["User"], "ondelete": "restrict" }), "ondelete", "onDelete"),
            (json!({ "type": "enum", "values": ["a"], "vaules": ["b"] }), "vaules", "values"),
        ] {
            let (found, message) = schema_error(field(spec));
            assert_eq!(found, format!("types.User.fields.email.{path}"));
            assert!(message.ends_with(&format!("did you mean '{meant}'?")), "{message}");
        }
        assert_eq!(
            schema_error(field(
                json!({ "type": "list", "of": { "type": "list", "of": { "type": "string", "x": 1 } } })
            )),
            is("types.User.fields.email.of.of.x", "unknown key 'x' in types.User.fields.email.of.of")
        );
        assert_eq!(
            schema_error(json!({ "relatons": {} })),
            is("relatons", "unknown key 'relatons' in the schema: did you mean 'relations'?")
        );
        assert_eq!(
            schema_error(json!({ "types": { "User": { "additionalfields": true } } })).0,
            "types.User.additionalfields"
        );
        assert_eq!(
            schema_error(json!({ "relations": { "knows": { "endpoints": [
                { "source": "User", "target": "User" },
                { "source": "User", "target": "User", "wieghted": true }
            ] } } })),
            is(
                "relations.knows.endpoints[1].wieghted",
                "unknown key 'wieghted' in relations.knows.endpoints[1] (known keys: source, target)"
            )
        );
    }

    #[test]
    fn a_relation_that_names_its_types_with_from_and_to_is_shown_endpoints() {
        for relation in [json!({ "from": "Thread", "to": "Message" }), json!({ "to": ["Message"], "weighted": true })] {
            let (path, message) = schema_error(json!({ "relations": { "contains": relation } }));
            assert!(["relations.contains.from", "relations.contains.to"].contains(&path.as_str()), "{path}");
            let shape = r#""endpoints": [{ "source": "A", "target": "B" }]"#;
            assert!(message.contains(shape), "{message}");
        }
        // The shape it is shown is one it would accept.
        parse_schema(&json!({ "relations": { "contains": { "endpoints": [{ "source": "A", "target": "B" }] } } }))
            .unwrap();
    }

    #[test]
    fn a_relation_key_of_an_elmdb_1_schema_is_refused_because_nothing_enforces_it() {
        // elmdb 1 kept one edge per value of `key` and updated it. Dropping the key would keep every link instead.
        let (path, message) = schema_error(json!({ "relations": {
            "references": { "cardinality": "manyToMany", "key": ["via"], "endpoints": [{ "source": "A", "target": "A" }] }
        } }));
        assert_eq!(path, "relations.references.key");
        assert!(message.contains("a manyToMany relation keeps every link"), "{message}");
    }

    #[test]
    fn the_top_level_of_an_elmdb_1_schema_is_told_where_each_key_went() {
        for (key, says) in [("collation", "\"locale\""), ("ranks", "\"kind\": \"rank\""), ("roles", "known keys")] {
            let (path, message) = schema_error(json!({ "types": {}, key: {} }));
            assert_eq!(path, key);
            assert!(message.contains(says), "{message}");
        }
        // Both replacements are what the schema takes.
        parse_schema(&json!({ "relations": { "cites": {} }, "types": { "A": {
            "fields": { "title": { "type": "string" } },
            "indexes": {
                "order": { "kind": "order", "field": "title", "locale": "en" },
                "rank": { "kind": "rank", "relations": ["cites"] }
            }
        } } }))
        .unwrap();
    }

    #[test]
    fn the_vector_index_of_an_elmdb_1_schema_is_told_what_replaced_each_key() {
        // docs/architecture/schema.md, one key at a time in the order they are met.
        let mut index = json!({
            "kind": "vector", "metric": "cosine", "precision": "f32", "from": ["title", "body"], "chunk": "paragraph",
            "dims": 384, "model": "bge-small-en-v1.5"
        });
        for (key, says) in
            [("metric", "always measures cosine"), ("precision", "\"quantization\""), ("from", "\"fields\"")]
        {
            let (path, message) = schema_error(json!({ "types": { "Note": { "indexes": { "meaning": index } } } }));
            assert_eq!(path, format!("types.Note.indexes.meaning.{key}"));
            assert!(message.contains(says), "{message}");
            index.as_object_mut().unwrap().shift_remove(key);
        }
        // Nothing in elmdb 3 does what these did, so they are only refused.
        for key in ["chunk", "model"] {
            let (path, message) = schema_error(json!({ "types": { "Note": { "indexes": { "meaning": index } } } }));
            assert_eq!(path, format!("types.Note.indexes.meaning.{key}"));
            assert!(message.ends_with("(known keys: fields, dims, quantization)"), "{message}");
            index.as_object_mut().unwrap().shift_remove(key);
        }
    }

    #[test]
    fn any_other_schema_mistake_says_which_part_it_is_in() {
        let (path, message) = schema_error(json!({ "types": {
            "A": { "fields": { "t": { "type": "string" } } },
            "B": { "indexes": { "emb": { "kind": "vector", "dims": 3 } } }
        } }));
        assert_eq!(path, "types.B.indexes.emb");
        assert_eq!(message, "invalid schema at types.B.indexes.emb: missing field `fields`");

        let (path, message) = schema_error(json!({ "types": { "B": { "fields": { "t": { "type": "text" } } } } }));
        assert_eq!(path, "types.B.fields.t");
        assert!(message.contains("unknown variant `text`"), "{message}");

        let (path, message) =
            schema_error(json!({ "types": { "B": { "fields": { "t": { "type": "string", "optional": 1 } } } } }));
        assert_eq!(path, "types.B.fields.t");
        assert!(message.contains("`optional`"), "{message}");

        let (path, message) = schema_error(json!({ "types": [] }));
        assert_eq!(path, "");
        assert!(message.starts_with("invalid schema: "), "{message}");
    }

    #[test]
    fn an_array_is_not_an_empty_schema_or_query() {
        assert_eq!(parse_schema(&json!([])).unwrap_err().code, ErrorCode::InvalidSchema);
        assert_eq!(parse_query_spec(&json!([{ "kind": "allEntities" }])).unwrap_err().code, ErrorCode::InvalidArgument);
    }

    #[test]
    fn a_misspelled_query_key_is_refused_wherever_it_is() {
        let step =
            |step: Value| json!({ "source": { "kind": "allEntities" }, "steps": [{ "kind": "distinct" }, step] });
        for (spec, path, meant) in [
            (json!({ "source": { "kind": "allEntities" }, "step": [] }), "step", "steps"),
            (
                json!({ "source": { "kind": "type", "typeName": "A", "includTrashed": true } }),
                "source.includTrashed",
                "includeTrashed",
            ),
            (step(json!({ "kind": "orderSlice", "by": "id", "dir": "asc", "limt": 1 })), "steps[1].limt", "limit"),
            (
                step(json!({ "kind": "filter", "expr": { "op": "and", "filters": [
                    { "op": "isNull", "field": "a" },
                    { "op": "not", "filter": { "op": "hasLink", "dir": "out", "relKind": "x" } }
                ] } })),
                "steps[1].expr.filters[1].filter.relKind",
                "relKinds",
            ),
            (
                step(json!({ "kind": "score", "spec": { "kind": "fuse", "inputs": [
                    [{ "kind": "rankIndex", "index": "r" }, 1.0],
                    [{ "kind": "bm25f", "index": "t", "query": "q", "requireall": true }, 1.0]
                ] } })),
                "steps[1].spec.inputs[1][0].requireall",
                "requireAll",
            ),
            (
                json!({ "source": { "kind": "allEntities" }, "terminal": { "kind": "rows", "feilds": ["a"] } }),
                "terminal.feilds",
                "fields",
            ),
        ] {
            let (found, message) = query_error(spec);
            assert_eq!(found, path);
            assert!(message.ends_with(&format!("did you mean '{meant}'?")), "{message}");
        }
        // Kinds that take no keys refuse one too.
        assert_eq!(
            query_error(step(json!({ "kind": "distinct", "by": "id" }))),
            is("steps[1].by", "unknown key 'by' in steps[1]")
        );
        assert_eq!(
            query_error(json!({ "source": { "kind": "allEntities" }, "terminal": { "kind": "count", "limit": 1 } })).0,
            "terminal.limit"
        );
    }

    #[test]
    fn every_kind_of_field_type_still_reads_back_what_it_writes() {
        let schema = parse_schema(&json!({
            "$schema": SCHEMA_LANGUAGE,
            "types": { "All": { "fields": {
                "s": { "type": "string" }, "n": { "type": "number" }, "i": { "type": "integer" },
                "i64": { "type": "int64", "optional": true }, "b": { "type": "boolean" }, "by": { "type": "bytes" },
                "t": { "type": "timestamp", "nullable": true }, "o": { "type": "object" }, "a": { "type": "any" },
                "e": { "type": "enum", "values": ["x"] }, "r": { "type": "ref", "to": ["All"], "optional": true },
                "l": { "type": "list", "of": { "type": "ref", "to": ["All"], "onDelete": "allowDangling" } }
            } } }
        }))
        .unwrap();
        let written = serde_json::to_value(&schema).unwrap();
        assert_eq!(parse_schema(&written).unwrap(), schema);
        assert_eq!(serde_json::from_str::<Schema>(&written.to_string()).unwrap(), schema);
        let field = &schema.types["All"].fields["t"];
        assert!(field.nullable && !field.optional);
    }

    #[test]
    fn a_key_with_nothing_near_it_is_answered_with_the_keys_there_are() {
        assert_eq!(hint("unqiue", &["fields", "unique"]), ": did you mean 'unique'?");
        assert_eq!(hint("readonly", &["readOnly", "schema"]), ": did you mean 'readOnly'?");
        assert_eq!(hint("colour", &["readOnly", "schema"]), " (known keys: readOnly, schema)");
        assert_eq!(edits("", "abc"), 3);
        assert_eq!(edits("kitten", "sitting"), 3);
        assert_eq!(edits("ab", "ba"), 1);
        let error = unknown_key("readonly", "open options", ["readOnly"]);
        assert_eq!(error.message, "unknown key 'readonly' in open options: did you mean 'readOnly'?");
        assert_eq!((error.code, error.path.as_deref()), (ErrorCode::InvalidArgument, Some("readonly")));
    }

    #[test]
    fn the_distance_between_two_keys_counts_each_kind_of_slip() {
        for (a, b, slips) in [
            ("", "", 0),
            ("", "abc", 3),
            ("abc", "", 3),
            ("abc", "abc", 0),
            ("ab", "a", 1),
            ("a", "ab", 1),
            ("ab", "xab", 1),
            ("abc", "axc", 1),
            ("ab", "ba", 1),
            ("kitten", "sitting", 3),
            // Swapped neighbours are not changed once more.
            ("ca", "abc", 3),
        ] {
            assert_eq!((edits(a, b), edits(b, a)), (slips, slips), "{a} and {b}");
        }
    }

    #[test]
    fn a_key_is_taken_for_another_if_at_most_a_third_of_it_is_wrong() {
        let known = ["cardinality", "kind"];
        for (key, meant) in [
            // Three slips in nine characters, then four.
            ("cardnxlty", Some("cardinality")),
            ("cxrdnxlty", None),
            // Two slips in eight characters, then three.
            ("cardinay", None),
            ("cardnaty", None),
            ("CARDNALTY", Some("cardinality")),
            // A short key may have one.
            ("kinds", Some("kind")),
            ("kin", Some("kind")),
            ("kd", None),
        ] {
            let expected = match meant {
                Some(meant) => format!(": did you mean '{meant}'?"),
                None => " (known keys: cardinality, kind)".to_owned(),
            };
            assert_eq!(hint(key, &known), expected, "{key}");
        }
        assert_eq!(hint("anything", &[]), "");
    }
}
