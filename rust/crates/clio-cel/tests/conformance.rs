use clio_cel::{Symbols, compile};
use clio_compute::{Registers, RowSlots, Scalar as S, Type};
use serde_json::Value;

// Checked logic and signed integer cases from google/cel-spec v0.24.0,
// tests/simple/testdata/{logic,integer_math}.textproto. Null denotes eval_error.
#[test]
fn upstream() {
    let cases: Vec<(String, Value)> =
        serde_json::from_str(include_str!("cel-vectors.json")).unwrap();
    for (src, expected) in cases {
        let (prog, _) = compile(&src, "select", &Symbols::new(), &Symbols::new()).unwrap();
        assert_eq!(
            prog.eval(&RowSlots(vec![]), &mut Registers::default()),
            if expected.is_null() {
                S::Error
            } else {
                S::from_json(&expected)
            },
            "{src}"
        );
    }
}
#[test]
fn profile() {
    let fields = Symbols::from([("n".into(), (0, Type::Int))]);
    for src in [
        "-7 / 3 == -2",
        "double(n) / 2.0 == 1.5",
        "'n' in attributes && attributes['n'] == 3",
        "timestamp('2024-02-29T00:00:00Z') + duration('24h') == timestamp('2024-03-01T00:00:00Z')",
        "size(b'é') == 2 && 'é'.size() == 1",
        "'abc'.startsWith('a') && 'abc'.endsWith('c') && 'abc'.contains('b')",
        "(true ? n : 0) == 3",
    ] {
        let (prog, _) = compile(src, "select", &fields, &fields).unwrap();
        assert_eq!(
            prog.eval(&RowSlots(vec![S::Int(3)]), &mut Registers::default()),
            S::Bool(true),
            "{src}"
        );
    }
    let (_, lint) = compile("n / 2", "post", &fields, &fields).unwrap();
    assert_eq!(lint[0].code, "CEL_INTEGER_RATIO");
    assert!(lint[0].suggestion.contains("double("));
}
#[test]
fn rejects() {
    for (src, code) in [
        ("now()", "CEL_CLOCK"),
        ("attributes[key]", "CEL_DYNAMIC_KEY"),
        ("'x'.matches(pattern)", "CEL_REGEX"),
        ("[1].map(x,x)", "CEL_COMPREHENSION"),
        ("f()", "CEL_FUNCTION"),
        ("1 + true", "CEL_TYPE"),
        ("missing", "CEL_NAME"),
        ("true = false", "CEL_SYNTAX"),
        ("1 +", "CEL_SYNTAX"),
    ] {
        let e = compile(src, "select", &Symbols::new(), &Symbols::new()).unwrap_err();
        assert_eq!(e.code, code, "{src}");
        assert!(e.span[0] <= e.span[1] && e.span[1] <= src.len());
        assert!(!e.suggestion.is_empty());
    }
    assert!(compile(&"(".repeat(200), "select", &Symbols::new(), &Symbols::new()).is_err());
}
