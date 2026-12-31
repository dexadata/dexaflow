//! How a sink spells the column names it stores.

use std::borrow::Cow;

use serde::{Deserialize, Serialize};

/// How a sink stores a column name: as the stream spells it, or folded to
/// one case, as a warehouse that upper cases unquoted identifiers does. A
/// plan compares the names a sink published with the source's own through
/// the sink's fold, so a folded table does not read as all new columns.
///
/// The fold is of ASCII letters only, the letters an unquoted identifier
/// holds; any other character stays as it is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NameFold {
    /// Names are stored as the stream spells them.
    #[default]
    Exact,
    /// Names are stored in upper case.
    Upper,
    /// Names are stored in lower case.
    Lower,
}

impl NameFold {
    /// `name` as a sink with this fold stores it.
    #[must_use]
    pub fn apply(self, name: &str) -> Cow<'_, str> {
        match self {
            Self::Exact => Cow::Borrowed(name),
            Self::Upper => Cow::Owned(name.to_ascii_uppercase()),
            Self::Lower => Cow::Owned(name.to_ascii_lowercase()),
        }
    }

    /// The first two of `names` that this fold stores as one name, in the
    /// order given, with the name they share: a sink could not hold both.
    #[must_use]
    pub fn collision<'a>(
        self,
        names: impl IntoIterator<Item = &'a str>,
    ) -> Option<(&'a str, &'a str, String)> {
        if self == Self::Exact {
            return None;
        }
        let mut seen: std::collections::HashMap<String, &'a str> = std::collections::HashMap::new();
        for name in names {
            let folded = self.apply(name).into_owned();
            if let Some(first) = seen.get(&folded) {
                return Some((first, name, folded));
            }
            seen.insert(folded, name);
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fold_changes_ascii_letters_only() {
        assert_eq!(NameFold::Exact.apply("Order_Id"), "Order_Id");
        assert_eq!(NameFold::Upper.apply("Order_Id"), "ORDER_ID");
        assert_eq!(NameFold::Lower.apply("Order_Id"), "order_id");
        assert_eq!(NameFold::Upper.apply("preço"), "PREçO");
        assert_eq!(NameFold::default(), NameFold::Exact);
        assert_eq!(
            serde_json::to_string(&NameFold::Upper).unwrap_or_default(),
            "\"upper\""
        );
    }

    #[test]
    fn two_names_one_fold_stores_alike_collide() {
        let names = ["id", "Amount", "note", "AMOUNT", "ID"];
        assert_eq!(
            NameFold::Upper.collision(names),
            Some(("Amount", "AMOUNT", "AMOUNT".to_owned()))
        );
        assert_eq!(
            NameFold::Lower.collision(names),
            Some(("Amount", "AMOUNT", "amount".to_owned()))
        );
        assert_eq!(NameFold::Exact.collision(names), None);
        assert_eq!(NameFold::Upper.collision(["a", "b"]), None);
    }
}
