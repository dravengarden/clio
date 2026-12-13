use clio_cel::{Symbols, compile};
use clio_compute::{Registers, RowSlots, Scalar as S, Type};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    sync::atomic::{AtomicUsize, Ordering},
};
struct Counting;
static CALLS: AtomicUsize = AtomicUsize::new(0);
// SAFETY: all allocation operations forward the original pointer and layout unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}
#[global_allocator]
static ALLOC: Counting = Counting;
#[test]
fn both_tiers_are_allocation_free() {
    let fields = Symbols::from([
        ("n".into(), (0, Type::Int)),
        ("s".into(), (1, Type::String)),
    ]);
    let row = RowSlots(vec![S::Int(7), S::text("abc")]);
    for src in ["n >= 5 && s == 'abc'", "n * 2 > 10 && s.startsWith('a')"] {
        let (program, _) = compile(src, "select", &fields, &fields).unwrap();
        let mut regs = Registers::default();
        assert_eq!(program.eval(&row, &mut regs), S::Bool(true));
        let before = CALLS.load(Ordering::Relaxed);
        for _ in 0..10000 {
            black_box(program.eval(black_box(&row), &mut regs));
        }
        assert_eq!(CALLS.load(Ordering::Relaxed), before);
    }
}
