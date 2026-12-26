//! Schema policy across plans (ADR 0128 item 7).

use std::fmt;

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
}

impl fmt::Display for SchemaChange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Dropped(c) => write!(f, "column {c:?} was dropped"),
            Self::Added(c) => write!(f, "column {c:?} was added"),
            Self::Retyped { column, from, to } => {
                write!(f, "column {column:?} changed type from {from} to {to}")
            }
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
}
