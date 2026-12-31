//! Schema policy across plans (ADR 0128 item 7).

use std::fmt;

use dexaflow_engine_core::NameFold;

use crate::values::OnSchemaChange;

/// A column of a plan, as the schema policy compares it.
pub trait PlanColumn: Clone {
    /// The column name.
    fn name(&self) -> &str;
    /// The type as the source names it, for messages.
    fn source_type(&self) -> &str;
    /// Whether both read the same values the same way: same source type and
    /// same Arrow type.
    fn same_type(&self, other: &Self) -> bool;
}

/// A difference between two schemas of the same relation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaChange {
    /// A column is in the old schema and not in the new one.
    Dropped(String),
    /// A column is in the new schema and not in the old one.
    Added(String),
    /// A column kept its name and changed its type.
    Retyped {
        /// Column name.
        column: String,
        /// Old type as the source names it.
        from: String,
        /// New type as the source names it.
        to: String,
    },
    /// Two source columns are one name in a sink that folds names.
    FoldCollision {
        /// The first of the two, as the source spells it.
        first: String,
        /// The second, as the source spells it.
        second: String,
        /// The name the sink would store for both.
        stored: String,
    },
}

impl fmt::Display for SchemaChange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Dropped(c) => write!(f, "column {c:?} was dropped"),
            Self::Added(c) => write!(f, "column {c:?} was added"),
            Self::Retyped { column, from, to } => {
                write!(f, "column {column:?} changed type from {from} to {to}")
            }
            Self::FoldCollision {
                first,
                second,
                stored,
            } => write!(
                f,
                "columns {first:?} and {second:?} are both stored as {stored:?} by the sink; \
                 rename one in a view"
            ),
        }
    }
}

/// The first difference of `current` against `expected`, comparing names,
/// order and types exactly: what a data task checks before it reads.
#[must_use]
pub fn first_difference<C: PlanColumn>(expected: &[C], current: &[C]) -> Option<SchemaChange> {
    for old in expected {
        match current.iter().find(|c| c.name() == old.name()) {
            None => return Some(SchemaChange::Dropped(old.name().to_owned())),
            Some(new) if !new.same_type(old) => {
                return Some(SchemaChange::Retyped {
                    column: old.name().to_owned(),
                    from: old.source_type().to_owned(),
                    to: new.source_type().to_owned(),
                });
            }
            Some(_) => {}
        }
    }
    current
        .iter()
        .find(|c| !expected.iter().any(|o| o.name() == c.name()))
        .map(|c| SchemaChange::Added(c.name().to_owned()))
}

/// The columns a new plan reads, given the previous plan's columns and the
/// policy. Drops and type changes always fail. O(n x m) on column counts,
/// which are small.
///
/// # Errors
///
/// The first change the policy does not accept.
pub fn reconcile_schema<C: PlanColumn>(
    previous: &[C],
    current: &[C],
    policy: OnSchemaChange,
) -> Result<Vec<C>, SchemaChange> {
    for old in previous {
        let Some(new) = current.iter().find(|c| c.name() == old.name()) else {
            return Err(SchemaChange::Dropped(old.name().to_owned()));
        };
        if !new.same_type(old) {
            return Err(SchemaChange::Retyped {
                column: old.name().to_owned(),
                from: old.source_type().to_owned(),
                to: new.source_type().to_owned(),
            });
        }
    }
    let is_old = |c: &C| previous.iter().any(|o| o.name() == c.name());
    match policy {
        OnSchemaChange::Fail => match current.iter().find(|c| !is_old(c)) {
            Some(added) => Err(SchemaChange::Added(added.name().to_owned())),
            None => Ok(current.to_vec()),
        },
        OnSchemaChange::AddColumns => Ok(current.to_vec()),
        OnSchemaChange::IgnoreNew => Ok(current.iter().filter(|c| is_old(c)).cloned().collect()),
    }
}

/// Fails when two of `current` are one name in a sink that stores names
/// with `fold`: it could hold only one of them, whatever the policy. A
/// plan checks it on every load, the first included. O(n) on the column
/// count.
///
/// # Errors
///
/// [`SchemaChange::FoldCollision`], naming the first two such columns.
pub fn check_fold<C: PlanColumn>(current: &[C], fold: NameFold) -> Result<(), SchemaChange> {
    match fold.collision(current.iter().map(PlanColumn::name)) {
        Some((first, second, stored)) => Err(SchemaChange::FoldCollision {
            first: first.to_owned(),
            second: second.to_owned(),
            stored,
        }),
        None => Ok(()),
    }
}

/// The columns a new plan reads, given the column names of the published
/// table and the policy (ADR 0128 item 7), when no previous plan's schema
/// is known. The sink stores names with `fold`, so each source name is
/// compared folded; a difference is reported in the spelling of its side:
/// a dropped column as the sink stores it, an added one as the source
/// spells it. A dropped column always fails; the read keeps the source's
/// column order. O(n x m) on column counts, which are small.
///
/// # Errors
///
/// A fold collision, then the first change the policy does not accept.
pub fn reconcile_names<C: PlanColumn>(
    previous: &[String],
    current: &[C],
    policy: OnSchemaChange,
    fold: NameFold,
) -> Result<Vec<C>, SchemaChange> {
    check_fold(current, fold)?;
    let stored: Vec<std::borrow::Cow<'_, str>> =
        current.iter().map(|c| fold.apply(c.name())).collect();
    if let Some(gone) = previous
        .iter()
        .find(|old| !stored.iter().any(|s| s == old.as_str()))
    {
        return Err(SchemaChange::Dropped(gone.clone()));
    }
    let is_old = |c: &C| previous.iter().any(|p| *p == fold.apply(c.name()));
    match policy {
        OnSchemaChange::Fail => match current.iter().find(|c| !is_old(c)) {
            Some(added) => Err(SchemaChange::Added(added.name().to_owned())),
            None => Ok(current.to_vec()),
        },
        OnSchemaChange::AddColumns => Ok(current.to_vec()),
        OnSchemaChange::IgnoreNew => Ok(current.iter().filter(|c| is_old(c)).cloned().collect()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, PartialEq)]
    struct Col(&'static str, &'static str);

    impl PlanColumn for Col {
        fn name(&self) -> &str {
            self.0
        }
        fn source_type(&self) -> &str {
            self.1
        }
        fn same_type(&self, other: &Self) -> bool {
            self.1 == other.1
        }
    }

    #[test]
    fn schema_changes_name_the_column_and_the_types() {
        assert_eq!(
            SchemaChange::Dropped("a".into()).to_string(),
            "column \"a\" was dropped"
        );
        assert_eq!(
            SchemaChange::Added("b".into()).to_string(),
            "column \"b\" was added"
        );
        assert_eq!(
            SchemaChange::Retyped {
                column: "c".into(),
                from: "int".into(),
                to: "bigint".into()
            }
            .to_string(),
            "column \"c\" changed type from int to bigint"
        );
    }

    #[test]
    fn schema_policies() {
        let prev = [Col("a", "int"), Col("b", "text")];
        let added = [Col("a", "int"), Col("b", "text"), Col("c", "int")];
        assert_eq!(
            reconcile_schema(&prev, &added, OnSchemaChange::Fail),
            Err(SchemaChange::Added("c".into()))
        );
        assert_eq!(
            reconcile_schema(&prev, &added, OnSchemaChange::AddColumns).unwrap(),
            added.to_vec()
        );
        assert_eq!(
            reconcile_schema(&prev, &added, OnSchemaChange::IgnoreNew).unwrap(),
            prev.to_vec()
        );
        assert_eq!(
            reconcile_schema(&prev, &prev, OnSchemaChange::Fail).unwrap(),
            prev.to_vec()
        );
        for policy in [
            OnSchemaChange::Fail,
            OnSchemaChange::AddColumns,
            OnSchemaChange::IgnoreNew,
        ] {
            assert_eq!(
                reconcile_schema(&prev, &[Col("a", "int")], policy),
                Err(SchemaChange::Dropped("b".into()))
            );
            assert_eq!(
                reconcile_schema(&prev, &[Col("a", "bigint"), Col("b", "text")], policy),
                Err(SchemaChange::Retyped {
                    column: "a".into(),
                    from: "int".into(),
                    to: "bigint".into()
                })
            );
        }
    }

    #[test]
    fn a_data_task_sees_the_first_difference() {
        let plan = [Col("a", "int"), Col("b", "text")];
        assert_eq!(first_difference(&plan, &plan), None);
        assert_eq!(
            first_difference(&plan, &[Col("a", "int")]),
            Some(SchemaChange::Dropped("b".into()))
        );
        assert_eq!(
            first_difference(&plan, &[Col("a", "int"), Col("b", "blob")]),
            Some(SchemaChange::Retyped {
                column: "b".into(),
                from: "text".into(),
                to: "blob".into()
            })
        );
        assert_eq!(
            first_difference(&plan, &[Col("a", "int"), Col("b", "text"), Col("z", "int")]),
            Some(SchemaChange::Added("z".into()))
        );
    }

    const POLICIES: [OnSchemaChange; 3] = [
        OnSchemaChange::Fail,
        OnSchemaChange::AddColumns,
        OnSchemaChange::IgnoreNew,
    ];

    fn names(n: &[&str]) -> Vec<String> {
        n.iter().map(|&s| s.to_owned()).collect()
    }

    #[test]
    fn published_names_decide_the_next_plan_by_policy() {
        let prev = names(&["a", "b"]);
        let same = [Col("a", "int"), Col("b", "text")];
        let added = [Col("a", "int"), Col("c", "int"), Col("b", "text")];
        for p in POLICIES {
            assert_eq!(
                reconcile_names(&prev, &same, p, NameFold::Exact),
                Ok(same.to_vec())
            );
            // A type is the sink's to compare: the same names pass here.
            let retyped = [Col("a", "bigint"), Col("b", "text")];
            assert_eq!(
                reconcile_names(&prev, &retyped, p, NameFold::Exact),
                Ok(retyped.to_vec())
            );
            assert_eq!(
                reconcile_names(
                    &prev,
                    &[Col("c", "int"), Col("a", "int")],
                    p,
                    NameFold::Exact
                ),
                Err(SchemaChange::Dropped("b".into())),
                "a dropped column wins over an added one"
            );
        }
        assert_eq!(
            reconcile_names(&prev, &added, OnSchemaChange::Fail, NameFold::Exact),
            Err(SchemaChange::Added("c".into()))
        );
        assert_eq!(
            reconcile_names(&prev, &added, OnSchemaChange::AddColumns, NameFold::Exact),
            Ok(added.to_vec())
        );
        assert_eq!(
            reconcile_names(&prev, &added, OnSchemaChange::IgnoreNew, NameFold::Exact),
            Ok(same.to_vec())
        );
    }

    #[test]
    fn a_folding_sink_compares_its_names_through_the_fold() {
        let prev = names(&["ID", "AMOUNT"]);
        let same = [Col("id", "bigint"), Col("amount", "text")];
        for p in POLICIES {
            assert_eq!(
                reconcile_names(&prev, &same, p, NameFold::Upper),
                Ok(same.to_vec())
            );
            // A dropped column is the sink's name; nothing in the source has it.
            assert_eq!(
                reconcile_names(&prev, &same[..1], p, NameFold::Upper),
                Err(SchemaChange::Dropped("AMOUNT".into()))
            );
        }
        let added = [
            Col("id", "bigint"),
            Col("Note", "text"),
            Col("amount", "text"),
        ];
        // An added column is named as the source spells it.
        assert_eq!(
            reconcile_names(&prev, &added, OnSchemaChange::Fail, NameFold::Upper),
            Err(SchemaChange::Added("Note".into()))
        );
        assert_eq!(
            reconcile_names(&prev, &added, OnSchemaChange::IgnoreNew, NameFold::Upper),
            Ok(same.to_vec())
        );
        assert_eq!(
            reconcile_names(
                &names(&["id", "amount"]),
                &same,
                OnSchemaChange::Fail,
                NameFold::Lower
            ),
            Ok(same.to_vec())
        );
        // Without the fold every column would be new and both old ones gone.
        assert_eq!(
            reconcile_names(&prev, &same, OnSchemaChange::Fail, NameFold::Exact),
            Err(SchemaChange::Dropped("ID".into()))
        );
    }

    #[test]
    fn two_source_columns_one_folded_name_fail_under_every_policy() {
        let current = [
            Col("id", "bigint"),
            Col("Amount", "text"),
            Col("AMOUNT", "int"),
        ];
        let collide = SchemaChange::FoldCollision {
            first: "Amount".into(),
            second: "AMOUNT".into(),
            stored: "AMOUNT".into(),
        };
        assert_eq!(check_fold(&current, NameFold::Upper), Err(collide.clone()));
        for p in POLICIES {
            assert_eq!(
                reconcile_names(&names(&["ID"]), &current, p, NameFold::Upper),
                Err(collide.clone())
            );
            assert_eq!(
                reconcile_names(&names(&["ID", "AMOUNT"]), &current, p, NameFold::Upper),
                Err(collide.clone()),
                "the collision wins over every other change"
            );
        }
        assert_eq!(check_fold(&current, NameFold::Exact), Ok(()));
        assert_eq!(
            collide.to_string(),
            "columns \"Amount\" and \"AMOUNT\" are both stored as \"AMOUNT\" by the sink; \
             rename one in a view"
        );
    }
}
