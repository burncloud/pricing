use kernel::model::{ChannelId, ModelId, PlatformId};

use crate::{
    AmbiguousCandidates, ChannelModelName, ChannelModelNameError, MapRule, MappedEntry,
    MappingBatch, MappingOutcome, MappingRule, MappingRules, MappingTable, OfficialModel,
    OfficialModels, RulesError, UnmappedEntry, UnmappedReason,
};

fn ch(id: &str) -> ChannelId {
    ChannelId::new(id.to_owned())
}
fn cm(raw: &str) -> ChannelModelName {
    ChannelModelName::new(raw).expect("valid")
}
fn off(platform: &str, model: &str) -> OfficialModel {
    OfficialModel::new(
        PlatformId::new(platform.to_owned()),
        ModelId::new(model.to_owned()),
    )
}
fn rule(channel: &str, model: &str, platform: &str, target: &str) -> MappingRule {
    MappingRule::new(ch(channel), cm(model), off(platform, target))
}
fn build_rules(entries: impl IntoIterator<Item = MappingRule>) -> MappingRules {
    MappingRules::new(entries).expect("valid")
}
fn ok(platform: &str, model: &str, rule: MapRule) -> MappingOutcome {
    let official = off(platform, model);
    MappingOutcome::Mapped { official, rule }
}
fn fail(channel: &str, model: &str, reason: UnmappedReason) -> MappingOutcome {
    MappingOutcome::Unmapped {
        channel: ch(channel),
        channel_model: cm(model),
        reason,
    }
}
fn miss(channel: &str, model: &str) -> MappingOutcome {
    fail(channel, model, UnmappedReason::NoExactMatch)
}
fn unknown(channel: &str, model: &str, platform: &str, target: &str) -> MappingOutcome {
    let official = off(platform, target);
    let reason = UnmappedReason::OfficialModelUnknown { official };
    fail(channel, model, reason)
}
fn ambig(channel: &str, model: &str, candidates: Vec<OfficialModel>) -> MappingOutcome {
    let candidates = AmbiguousCandidates::new(candidates).expect("two");
    fail(channel, model, UnmappedReason::Ambiguous { candidates })
}
fn unmapped_entry(channel: &str, model: &str, reason: UnmappedReason) -> UnmappedEntry {
    UnmappedEntry::new(ch(channel), cm(model), reason)
}
fn run_cases(table: &MappingTable, cases: &[(&str, &str, MappingOutcome)]) {
    for (channel, input, expected) in cases {
        let actual = table.map(&ch(channel), &cm(input));
        assert_eq!(&actual, expected, "{channel}:{input:?}");
        let is_ok = matches!(expected, MappingOutcome::Mapped { .. });
        assert_eq!(actual.is_mapped(), is_ok, "{channel}:{input:?}");
    }
}

#[test]
fn channel_model_name_validation_and_preservation() {
    use ChannelModelNameError::{ContainsNul, Empty};

    assert_eq!(ChannelModelName::new(""), Err(Empty));
    for raw in ["\0", "gpt-4o\0", "\0gpt-4o", "gpt\u{0}4o"] {
        assert_eq!(ChannelModelName::new(raw), Err(ContainsNul), "{raw:?}");
    }
    for raw in ["gpt-4o", "GPT-4o", " gpt-4o", "gpt-4o ", " gpt-4o ", " "] {
        let parsed = cm(raw);
        assert_eq!(parsed.as_str(), raw);
        assert_eq!(parsed.to_string(), raw);
    }
}

#[test]
fn official_models_dedup_sort_and_rules_construction() {
    let (g4o, g4) = (off("openai", "gpt-4o"), off("openai", "gpt-4"));
    let cl = off("anthropic", "claude");
    let models = OfficialModels::new([g4o.clone(), cl.clone(), g4o.clone(), g4.clone()]);
    assert_eq!(models.as_slice(), &[cl, g4, g4o]);
    let r1 = rule("qiniu", "openai/gpt-4o", "openai", "gpt-4o");
    let r2 = rule("other", "openai/gpt-4o", "anthropic", "claude");
    let dedup = build_rules([r1.clone(), r1.clone(), r2.clone()]);
    assert_eq!(dedup, build_rules([r2, r1]));
    let base = rule("qiniu", "a", "openai", "gpt-4o");
    let conflicts = [
        [base.clone(), rule("qiniu", "a", "openai", "gpt-4")],
        [base, rule("qiniu", "a", "azure", "gpt-4o")],
    ];
    let expected = RulesError::Conflict {
        channel: ch("qiniu"),
        channel_model: cm("a"),
    };
    for entries in conflicts {
        assert_eq!(MappingRules::new(entries), Err(expected.clone()));
    }
}

#[test]
fn table_exact_mapping_success_and_no_guessing() {
    let (g4o, o3) = (off("openai", "gpt-4o"), off("openai", "o3-mini"));
    let (ds, cl) = (
        off("deepseek", "deepseek-r1-2025"),
        off("anthropic", "claude"),
    );
    let officials = OfficialModels::new([g4o, o3, ds, cl]);
    let rules = build_rules([
        rule("qiniu", "openai/gpt-4o", "openai", "gpt-4o"),
        rule("qiniu", "o3-mini", "openai", "o3-mini"),
        rule("other", "openai/gpt-4o", "anthropic", "claude"),
    ]);
    let table = MappingTable::new(officials, rules);
    let (id, ex) = (MapRule::Identical, MapRule::Explicit);
    let cases = [
        ("qiniu", "gpt-4o", ok("openai", "gpt-4o", id)),
        ("qiniu", "openai/gpt-4o", ok("openai", "gpt-4o", ex)),
        ("qiniu", "o3-mini", ok("openai", "o3-mini", ex)),
        ("qiniu", "unknown", miss("qiniu", "unknown")),
        ("qiniu", "gpt-4", miss("qiniu", "gpt-4")),
        (
            "qiniu",
            "gpt-4o-2024-08-06",
            miss("qiniu", "gpt-4o-2024-08-06"),
        ),
        ("qiniu", "deepseek-r1", miss("qiniu", "deepseek-r1")),
        ("qiniu", "GPT-4o", miss("qiniu", "GPT-4o")),
        ("qiniu", " gpt-4o", miss("qiniu", " gpt-4o")),
        ("qiniu", "gpt-4o ", miss("qiniu", "gpt-4o ")),
        ("backup", "openai/gpt-4o", miss("backup", "openai/gpt-4o")),
        ("other", "openai/gpt-4o", ok("anthropic", "claude", ex)),
    ];
    run_cases(&table, &cases);
}

#[test]
fn table_ambiguous_unknown_and_empty_officials() {
    let (oa, az) = (off("openai", "shared"), off("azure", "shared"));
    let (gpt4o, claude) = (off("openai", "gpt-4o"), off("anthropic", "claude"));
    let officials = OfficialModels::new([oa.clone(), az.clone(), gpt4o.clone(), claude.clone()]);
    let rules = build_rules([
        rule("qiniu", "ghost", "openai", "none"),
        rule("qiniu", "gpt-4o", "anthropic", "claude"),
        rule("qiniu", "shared", "anthropic", "claude"),
        rule("other", "gpt-4o", "openai", "none"),
        rule("alt", "shared", "openai", "none"),
    ]);
    let table = MappingTable::new(officials, rules);
    let cases = [
        (
            "qiniu",
            "ghost",
            unknown("qiniu", "ghost", "openai", "none"),
        ),
        (
            "other",
            "gpt-4o",
            unknown("other", "gpt-4o", "openai", "none"),
        ),
        ("alt", "shared", unknown("alt", "shared", "openai", "none")),
        (
            "qiniu",
            "gpt-4o",
            ambig("qiniu", "gpt-4o", vec![claude.clone(), gpt4o]),
        ),
        (
            "other",
            "shared",
            ambig("other", "shared", vec![az.clone(), oa.clone()]),
        ),
        (
            "qiniu",
            "shared",
            ambig("qiniu", "shared", vec![claude, az, oa]),
        ),
    ];
    run_cases(&table, &cases);
    let empty_rules = build_rules([rule("qiniu", "openai/gpt-4o", "openai", "gpt-4o")]);
    let empty = MappingTable::new(OfficialModels::new([]), empty_rules);
    let empty_cases = [
        ("qiniu", "gpt-4o", miss("qiniu", "gpt-4o")),
        (
            "qiniu",
            "openai/gpt-4o",
            unknown("qiniu", "openai/gpt-4o", "openai", "gpt-4o"),
        ),
    ];
    run_cases(&empty, &empty_cases);
}

#[test]
fn map_all_preserves_order_and_duplicates() {
    let gpt4o = off("openai", "gpt-4o");
    let rules = build_rules([
        rule("qiniu", "openai/gpt-4o", "openai", "gpt-4o"),
        rule("qiniu", "ghost", "openai", "none"),
    ]);
    let table = MappingTable::new(OfficialModels::new([gpt4o.clone()]), rules);
    let raw = ["gpt-4o", "no", "openai/gpt-4o", "gpt-4o", "no", "ghost"];
    let names = raw.map(cm);
    let m1 = MappedEntry::new(cm("gpt-4o"), gpt4o.clone(), MapRule::Identical);
    let m2 = MappedEntry::new(cm("openai/gpt-4o"), gpt4o, MapRule::Explicit);
    let no_match = unmapped_entry("qiniu", "no", UnmappedReason::NoExactMatch);
    let official = off("openai", "none");
    let bad_reason = UnmappedReason::OfficialModelUnknown { official };
    let bad_rule = unmapped_entry("qiniu", "ghost", bad_reason);
    let mapped = vec![m1.clone(), m2, m1];
    let unmapped = vec![no_match.clone(), no_match, bad_rule];
    let batch = table.map_all(&ch("qiniu"), &names);
    assert_eq!(batch, MappingBatch::new(mapped, unmapped));
}

#[test]
fn ambiguous_candidates_requires_two_distinct_and_normalizes() {
    let g4o = off("openai", "gpt-4o");
    let g4 = off("openai", "gpt-4");
    let cl = off("anthropic", "claude");
    assert_eq!(AmbiguousCandidates::new([]), None);
    assert_eq!(AmbiguousCandidates::new([g4o.clone()]), None);
    assert_eq!(AmbiguousCandidates::new([g4o.clone(), g4o.clone()]), None);
    let two = [g4o.clone(), g4.clone()];
    let pair = AmbiguousCandidates::new(two).expect("two");
    assert_eq!(pair.as_slice(), &[g4.clone(), g4o.clone()]);
    let raw = [g4o.clone(), cl.clone(), g4o.clone(), g4.clone()];
    let normalized = AmbiguousCandidates::new(raw).expect("three");
    assert_eq!(normalized.as_slice(), &[cl, g4, g4o]);
}

#[test]
fn ambiguous_candidates_into_vec_and_into_iter_preserve_order_and_dedup() {
    let g4o = off("openai", "gpt-4o");
    let g4 = off("openai", "gpt-4");
    let cl = off("anthropic", "claude");
    let raw = [g4o.clone(), cl.clone(), g4o.clone(), g4.clone()];
    let candidates = AmbiguousCandidates::new(raw).expect("three");
    let expected = candidates.as_slice().to_vec();
    assert_eq!(expected, vec![cl, g4, g4o]);
    assert_eq!(candidates.clone().into_vec(), expected);
    let iter: std::vec::IntoIter<OfficialModel> = candidates.into_iter();
    assert_eq!(iter.collect::<Vec<_>>(), expected);
}

#[test]
fn unmapped_entry_converts_into_unmapped_outcome() {
    let two = [off("openai", "gpt-4o"), off("anthropic", "claude")];
    let candidates = AmbiguousCandidates::new(two).expect("two");
    let reason = UnmappedReason::Ambiguous { candidates };
    let entry = unmapped_entry("qiniu", "gpt-4o", reason.clone());
    let outcome = MappingOutcome::from(entry);
    assert_eq!(outcome, fail("qiniu", "gpt-4o", reason));
    assert!(!outcome.is_mapped());
}
