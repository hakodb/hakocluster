//! The C ABI's JSON query grammar (issue #62).
//!
//! The grammar is the **server's** query contract, key for key: a query
//! written for the server's HTTP API works here unchanged. The translation
//! mirrors the server's own driver (`hakobackend-db-hako`): the same
//! filter operators, the same OR/NOT/elemMatch groups, the same
//! projection, ordering, paging and cursor bounds.
//!
//! Two rules hold everywhere here:
//!
//! * **Loud, never a silently wrong answer.** A key the grammar does not
//!   implement is **refused** by name (`unsupported query key 'order_by'`),
//!   and an operator it does not implement is refused too — the engine's
//!   own discipline, at the JSON boundary.
//! * **The legacy shapes keep working.** `where` (a single filter) and
//!   `limit` were the first grammar; they stay, and `where` now carries
//!   the full operator set.

use hakodb::document::value::Value;
use hakodb::query::filter::{array_all_predicate, Filter, Operator};
use hakodb::query::query::Query;

/// Every key the grammar accepts.
const KNOWN_KEYS: &[&str] = &[
    // the collection (required)
    "collection",
    // the filters
    "filters",
    // the cluster's legacy single filter
    "where",
    // the filter groups
    "or_groups",
    "not_groups",
    "not_or_groups",
    // the elemMatch clauses
    "elem_match",
    // the projection
    "fields",
    // the ordering (the server's `orderBy` alias included)
    "order_by",
    "orderBy",
    // the paging
    "limit",
    "offset",
    // the cursor bounds (the server's camelCase aliases included)
    "start_at",
    "startAt",
    "start_after",
    "startAfter",
    "end_at",
    "endAt",
    "end_before",
    "endBefore",
];

/// The server's filter operator (the wire names plus the legacy aliases
/// the server's `FilterOp::parse` accepts) -> the engine's operator.
fn parse_op(op: &str) -> Result<Operator, String> {
    let engine = match op {
        "==" | "eq" => Operator::Eq,
        "!=" | "ne" => Operator::Ne,
        ">" | "gt" => Operator::Gt,
        "<" | "lt" => Operator::Lt,
        ">=" | "gte" => Operator::Gte,
        "<=" | "lte" => Operator::Lte,
        "array-contains" => Operator::ArrayContains,
        "array-contains-any" => Operator::ArrayContainsAny,
        "in" => Operator::In,
        "match" => Operator::Match,
        "match-prefix" | "matchPrefix" => Operator::MatchPrefix,
        "contains" => Operator::Contains,
        "starts-with" | "startsWith" => Operator::StartsWith,
        "not-in" | "notIn" => Operator::NotIn,
        "array-all-eq" | "arrayAllEq" => Operator::ArrayAllEq,
        "between" => Operator::Between,
        "is-null" | "isNull" => Operator::IsNull,
        "is-not-null" | "isNotNull" => Operator::IsNotNull,
        "exists" => Operator::Exists,
        "like" => Operator::Like,
        "ends-with" | "endsWith" => Operator::EndsWith,
        "array-contains-all" | "arrayContainsAll" => Operator::ArrayContainsAll,
        "array-all" | "arrayAll" => Operator::ArrayAll,
        other => return Err(format!("unsupported filter op '{other}'")),
    };
    Ok(engine)
}

/// The `array-all` operand rides as `{"op": "<op>", "value": <rhs>}`; the
/// engine reads the same shape under its **canonical** op name. Nested
/// `array-all` predicates convert recursively.
fn array_all_operand(v: &serde_json::Value) -> Result<Value, String> {
    let obj = v
        .as_object()
        .ok_or("array-all needs {\"op\": \"<element-op>\", \"value\": <rhs>}")?;
    let op_s = obj
        .get("op")
        .and_then(|o| o.as_str())
        .ok_or("array-all predicate needs an \"op\" string")?;
    let op = parse_op(op_s)?;
    let rhs = obj
        .get("value")
        .ok_or("array-all predicate needs a \"value\"")?;
    let rhs = if op == Operator::ArrayAll {
        array_all_operand(rhs)?
    } else {
        Value::from_json(rhs.clone())?
    };
    Ok(array_all_predicate(op, rhs))
}

/// One filter: `{"field": "...", "op": "...", "value": ...}`.
fn parse_filter(v: &serde_json::Value) -> Result<Filter, String> {
    let obj = v.as_object().ok_or("a filter must be an object")?;
    let field = obj
        .get("field")
        .and_then(|x| x.as_str())
        .ok_or("a filter needs field")?;
    let op_s = obj.get("op").and_then(|x| x.as_str()).unwrap_or("eq");
    let op = parse_op(op_s)?;
    let raw = obj.get("value").cloned().unwrap_or(serde_json::Value::Null);
    let value = if op == Operator::ArrayAll {
        array_all_operand(&raw)?
    } else {
        Value::from_json(raw)?
    };
    Ok(Filter {
        field: field.to_string(),
        op,
        value,
    })
}

/// A list of filters.
fn parse_filters(v: &serde_json::Value, what: &str) -> Result<Vec<Filter>, String> {
    let arr = v
        .as_array()
        .ok_or_else(|| format!("{what} must be an array of filters"))?;
    arr.iter().map(parse_filter).collect()
}

/// A list of filter groups (a list of lists). An empty group is refused:
/// it would be vacuously true, and the engine refuses the empty NOT
/// group itself.
fn parse_groups(v: &serde_json::Value, what: &str) -> Result<Vec<Vec<Filter>>, String> {
    let arr = v
        .as_array()
        .ok_or_else(|| format!("{what} must be an array of filter arrays"))?;
    arr.iter()
        .map(|group| {
            let filters = parse_filters(group, what)?;
            if filters.is_empty() {
                return Err(format!("{what} needs at least one filter per group"));
            }
            Ok(filters)
        })
        .collect()
}

/// The cursor bounds ride as a value or a list of values (the server's
/// own `bound()` mapping).
fn parse_bound(v: &serde_json::Value) -> Result<Vec<Value>, String> {
    match v {
        serde_json::Value::Array(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(Value::from_json(item.clone())?);
            }
            Ok(values)
        }
        other => Ok(vec![Value::from_json(other.clone())?]),
    }
}

/// A non-negative integer (the paging keys).
fn parse_count(v: &serde_json::Value, what: &str) -> Result<usize, String> {
    v.as_u64()
        .map(|n| n as usize)
        .ok_or_else(|| format!("{what} must be a non-negative integer"))
}

/// The projection (`fields`).
fn parse_fields(v: &serde_json::Value) -> Result<Vec<String>, String> {
    let arr = v
        .as_array()
        .ok_or("fields must be an array of field names")?;
    let mut out = Vec::with_capacity(arr.len());
    for f in arr {
        out.push(
            f.as_str()
                .ok_or("fields must be an array of field names")?
                .to_string(),
        );
    }
    Ok(out)
}

/// The ordering (`order_by`: a list of `{"field": "...", "direction":
/// "asc"|"desc"}`; the direction defaults to `asc`, like the server's).
fn parse_order_by(v: &serde_json::Value) -> Result<Vec<(String, bool)>, String> {
    let arr = v.as_array().ok_or("order_by must be an array")?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let obj = item.as_object().ok_or("an order_by entry must be an object")?;
        let field = obj
            .get("field")
            .and_then(|x| x.as_str())
            .ok_or("an order_by entry needs field")?;
        let direction = match obj.get("direction").and_then(|x| x.as_str()) {
            None | Some("asc") => true,
            Some("desc") => false,
            Some(other) => return Err(format!("unsupported order direction '{other}'")),
        };
        out.push((field.to_string(), direction));
    }
    Ok(out)
}

/// Parse the C ABI's query JSON into the engine's query.
///
/// The grammar is the server's contract; the translation mirrors the
/// server's own driver, so a query ported from the server's HTTP API
/// answers the same rows here.
pub fn parse_query(js: &str) -> Result<Query, String> {
    let v: serde_json::Value = serde_json::from_str(js).map_err(|e| e.to_string())?;
    let obj = v.as_object().ok_or("query must be a JSON object")?;
    // Every key the grammar does not implement is refused **by name**:
    // a typo must not turn into a silently different query.
    for key in obj.keys() {
        if !KNOWN_KEYS.contains(&key.as_str()) {
            return Err(format!("unsupported query key '{key}'"));
        }
    }
    let col = obj
        .get("collection")
        .and_then(|x| x.as_str())
        .ok_or("query needs collection")?;
    let mut q = Query::new(col);

    // The filters.
    if let Some(fs) = obj.get("filters") {
        for f in parse_filters(fs, "filters")? {
            q = q.where_filter(&f.field, f.op, f.value);
        }
    }
    // The cluster's legacy single filter - the same shape, now with the
    // full operator set.
    if let Some(w) = obj.get("where") {
        let f = parse_filter(w)?;
        q = q.where_filter(&f.field, f.op, f.value);
    }
    // The OR groups: the engine's flattened-any semantics, exactly the
    // server's contract (any filter in any group matches).
    if let Some(gs) = obj.get("or_groups") {
        for group in parse_groups(gs, "or_groups")? {
            for f in group {
                q = q.or_where(&f.field, f.op, f.value);
            }
        }
    }
    // The NOT groups (AND-combined, then negated) and the NOT-OR groups
    // (OR-combined, then negated).
    if let Some(gs) = obj.get("not_groups") {
        for group in parse_groups(gs, "not_groups")? {
            q = q.where_not(group);
        }
    }
    if let Some(gs) = obj.get("not_or_groups") {
        for group in parse_groups(gs, "not_or_groups")? {
            q = q.where_not_any(group);
        }
    }
    // The elemMatch clauses: the stored field must be an array holding an
    // element where every sub-filter holds.
    if let Some(ems) = obj.get("elem_match") {
        let arr = ems
            .as_array()
            .ok_or("elem_match must be an array of clauses")?;
        for em in arr {
            let em_obj = em.as_object().ok_or("an elem_match clause must be an object")?;
            let field = em_obj
                .get("field")
                .and_then(|x| x.as_str())
                .ok_or("an elem_match clause needs field")?;
            let subs = parse_filters(
                em_obj
                    .get("filters")
                    .ok_or("an elem_match clause needs filters")?,
                "elem_match filters",
            )?;
            if subs.is_empty() {
                return Err("elem_match needs at least one sub-filter".into());
            }
            q = q.elem_match(field, subs);
        }
    }
    // The projection.
    if let Some(fs) = obj.get("fields") {
        q.projection = parse_fields(fs)?;
    }
    // The ordering.
    let order_by = obj
        .get("order_by")
        .or_else(|| obj.get("orderBy"));
    if let Some(ob) = order_by {
        for (field, ascending) in parse_order_by(ob)? {
            q = q.order_by(&field, ascending);
        }
    }
    // The paging.
    if let Some(n) = obj.get("limit") {
        q = q.limit(parse_count(n, "limit")?);
    }
    if let Some(n) = obj.get("offset") {
        q = q.offset(parse_count(n, "offset")?);
    }
    // The cursor bounds.
    for (keys, what) in [
        (&["start_at", "startAt"][..], "start_at"),
        (&["start_after", "startAfter"][..], "start_after"),
        (&["end_at", "endAt"][..], "end_at"),
        (&["end_before", "endBefore"][..], "end_before"),
    ] {
        let bound = keys.iter().find_map(|k| obj.get(*k));
        if let Some(b) = bound {
            let values = parse_bound(b)?;
            match what {
                "start_at" => q.start_at = Some(values),
                "start_after" => q.start_after = Some(values),
                "end_at" => q.end_at = Some(values),
                _ => q.end_before = Some(values),
            }
        }
    }
    Ok(q)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hakodb::query::filter::FilterLogic;

    fn parse(js: &str) -> Query {
        parse_query(js).expect("the query must parse")
    }

    #[test]
    fn the_server_keys_are_all_implemented() {
        // The server's contract, key for key: every one of these keys
        // must be accepted (the alias included).
        let q = parse(
            r#"{
                "collection": "c",
                "filters": [{"field": "v", "op": ">=", "value": 1}],
                "or_groups": [[{"field": "v", "op": "eq", "value": 1}]],
                "not_groups": [[{"field": "v", "op": "eq", "value": 2}]],
                "not_or_groups": [[{"field": "v", "op": "eq", "value": 3}]],
                "elem_match": [{"field": "tags", "filters": [{"field": "", "op": "eq", "value": "x"}]}],
                "fields": ["v"],
                "order_by": [{"field": "v", "direction": "desc"}],
                "orderBy": [{"field": "v", "direction": "desc"}],
                "limit": 10,
                "offset": 5,
                "start_at": 1,
                "startAt": 1,
                "start_after": 2,
                "startAfter": 2,
                "end_at": 9,
                "endAt": 9,
                "end_before": 8,
                "endBefore": 8
            }"#,
        );
        assert_eq!(q.collection, "c");
        assert_eq!(q.filters.len(), 1);
        assert_eq!(q.or_groups.len(), 1);
        // The NOT groups and the NOT-OR groups both land in the engine's
        // one `not_groups` field — each group carries its own logic.
        assert_eq!(q.not_groups.len(), 2);
        assert_eq!(q.not_groups[0].logic, FilterLogic::And);
        assert_eq!(q.not_groups[1].logic, FilterLogic::Or);
        assert_eq!(q.elem_match.len(), 1);
        assert_eq!(q.projection, vec!["v".to_string()]);
        // The camelCase alias is a fallback: the canonical key wins.
        assert_eq!(q.order_by.len(), 1);
        assert_eq!(q.order_by[0].field, "v");
        assert!(!q.order_by[0].ascending);
        assert_eq!(q.limit, Some(10));
        assert_eq!(q.offset, Some(5));
        assert_eq!(q.start_at, Some(vec![Value::Int(1)]));
        assert_eq!(q.end_before, Some(vec![Value::Int(8)]));
    }

    #[test]
    fn an_unknown_key_is_refused_by_name() {
        let err = parse_query(r#"{"collection":"c","select":["v"]}"#)
            .expect_err("an unimplemented key must be refused");
        assert_eq!(err, "unsupported query key 'select'");
        let err = parse_query(r#"{"collection":"c","sort":["v"]}"#)
            .expect_err("a typo must be refused, not ignored");
        assert_eq!(err, "unsupported query key 'sort'");
    }

    #[test]
    fn the_old_silent_shapes_are_now_loud() {
        // The issue's exact silent cases: the old grammar ignored these
        // keys and answered something else.
        // - `offset` is now **honored** (not ignored).
        let q = parse(r#"{"collection":"c","offset":1}"#);
        assert_eq!(q.offset, Some(1));
        // - the old cluster-style `order_by` (a list of names) is the
        //   wrong shape for the server's contract: refused, not ignored.
        let err = parse_query(r#"{"collection":"c","order_by":["v"]}"#)
            .expect_err("the wrong order_by shape must be refused");
        assert_eq!(err, "an order_by entry must be an object");
        // - `select` is not the server's name for the projection: refused.
        let err = parse_query(r#"{"collection":"c","select":["v"]}"#)
            .expect_err("the old select key must be refused");
        assert_eq!(err, "unsupported query key 'select'");
    }

    #[test]
    fn an_unknown_operator_is_refused() {
        let err = parse_query(r#"{"collection":"c","where":{"field":"v","op":"regex","value":1}}"#)
            .expect_err("an unknown op must be refused");
        assert_eq!(err, "unsupported filter op 'regex'");
    }

    #[test]
    fn the_legacy_where_shape_still_works() {
        let q = parse(r#"{"collection":"c","where":{"field":"v","op":"eq","value":"one"},"limit":20}"#);
        assert_eq!(q.filters.len(), 1);
        assert_eq!(q.filters[0].op, Operator::Eq);
        assert_eq!(q.limit, Some(20));
    }

    #[test]
    fn the_operator_set_is_the_servers() {
        for (wire, expected) in [
            ("==", Operator::Eq),
            ("eq", Operator::Eq),
            ("!=", Operator::Ne),
            (">", Operator::Gt),
            ("<", Operator::Lt),
            (">=", Operator::Gte),
            ("<=", Operator::Lte),
            ("array-contains", Operator::ArrayContains),
            ("array-contains-any", Operator::ArrayContainsAny),
            ("in", Operator::In),
            ("match", Operator::Match),
            ("match-prefix", Operator::MatchPrefix),
            ("matchPrefix", Operator::MatchPrefix),
            ("contains", Operator::Contains),
            ("starts-with", Operator::StartsWith),
            ("startsWith", Operator::StartsWith),
            ("not-in", Operator::NotIn),
            ("notIn", Operator::NotIn),
            ("array-all-eq", Operator::ArrayAllEq),
            ("between", Operator::Between),
            ("is-null", Operator::IsNull),
            ("is-not-null", Operator::IsNotNull),
            ("exists", Operator::Exists),
            ("like", Operator::Like),
            ("ends-with", Operator::EndsWith),
            ("array-contains-all", Operator::ArrayContainsAll),
            ("array-all", Operator::ArrayAll),
        ] {
            assert_eq!(parse_op(wire).expect("the op must parse"), expected, "{wire}");
        }
    }

    #[test]
    fn the_array_all_operand_rides_the_canonical_op_name() {
        let q = parse(
            r#"{"collection":"c","filters":[{"field":"tags","op":"array-all","value":{"op":"match-prefix","value":"ru"}}]}"#,
        );
        let value = &q.filters[0].value;
        let map = match value {
            Value::Map(m) => m,
            other => panic!("the operand must be a map, got {other:?}"),
        };
        let op = match &map[0].1 {
            Value::String(s) => s.clone(),
            other => panic!("the op must be a string, got {other:?}"),
        };
        assert_eq!(op, "match_prefix");
    }

    #[test]
    fn an_empty_group_is_refused() {
        let err = parse_query(r#"{"collection":"c","not_groups":[[]]}"#)
            .expect_err("an empty NOT group must be refused");
        assert!(err.contains("at least one filter"), "got: {err}");
        let err = parse_query(r#"{"collection":"c","elem_match":[{"field":"t","filters":[]}]}"#)
            .expect_err("an empty elemMatch must be refused");
        assert!(err.contains("at least one sub-filter"), "got: {err}");
    }
}
