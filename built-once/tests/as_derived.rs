//! What `#[built_once]` makes says, copies and compares as the standard derives do.
use built_once::built_once;

macro_rules! both {
    ($($body:tt)*) => {
        mod ours { use super::*; #[built_once] #[derive(Debug, Clone, PartialEq, Eq, Hash)] $($body)* }
        mod std_ { #[derive(Debug, Clone, PartialEq, Eq, Hash)] $($body)* }
    };
}
both! {
    pub enum T {
        Unit,
        Empty {},
        None_(),
        One(i64),
        Two(String, Option<Box<T>>),
        Named { r#type: Vec<T>, #[cfg(any())] gone: NoSuchType, b: bool },
        #[cfg(any())]
        Gone(NoSuchType),
        Last(u8),
    }
}
mod s { use super::*; #[built_once] #[derive(Debug, Clone, PartialEq)] pub struct S { pub a: f64, pub b: Vec<u8> } }
mod d { #[derive(Debug, Clone, PartialEq)] pub struct S { pub a: f64, pub b: Vec<u8> } }
mod c { use super::*; #[built_once(Clone)] #[derive(Debug, Clone, PartialEq)] pub struct U(pub u8); }

macro_rules! some { ($t:ident) => {{
    use $t::T::*;
    let two = |t| Two("a\"b".into(), t);
    vec![Unit, Empty {}, None_(), One(-3), One(4), two(None), two(Some(Box::new(Unit))), two(Some(Box::new(One(1)))),
         Named { r#type: vec![], b: true }, Named { r#type: vec![Unit, two(None)], b: true }, Named { r#type: vec![Unit, two(None)], b: false }, Last(7)]
}} }

#[test]
fn says_copies_and_compares_as_the_standard_derives_do() {
    let (a, b) = (some!(ours), some!(std_));
    for (i, (x, y)) in a.iter().zip(&b).enumerate() {
        assert_eq!(format!("{x:?}"), format!("{y:?}"));
        assert_eq!(format!("{x:#?}"), format!("{y:#?}"));
        assert_eq!(format!("{:?}", x.clone()), format!("{y:?}"));
        for (j, (p, q)) in a.iter().zip(&b).enumerate() {
            assert_eq!(x == p, y == q, "{x:?} {p:?}");
            assert_eq!(x == p, i == j);
        }
    }
    let (x, y) = (s::S { a: f64::NAN, b: vec![1] }, d::S { a: f64::NAN, b: vec![1] });
    assert_eq!(format!("{x:#?}"), format!("{y:#?}"));
    assert!(x != x.clone() && y != y.clone(), "NaN is no NaN's equal");
    assert_eq!(c::U(3).clone(), c::U(3));
}
