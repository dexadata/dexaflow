//! How a destination stores the names it is given (Spec 0002): the one
//! fold rule every comparison of a stream's columns with a published
//! table goes through, written once here so no sink or source folds names
//! with code of its own.

use serde::{Deserialize, Serialize};

/// How a destination folds a column name it is given.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NameFold {
    /// The name is stored as given (Parquet, Iceberg, `BigQuery` today).
    #[default]
    Exact,
    /// The name is stored in upper case (Snowflake: `order_id` is
    /// `ORDER_ID`).
    Upper,
    /// The name is stored in lower case.
    Lower,
}

impl NameFold {
    /// The name a destination with this fold stores `name` under.
    #[must_use]
    pub fn apply(self, name: &str) -> String {
        match self {
            Self::Exact => name.to_owned(),
            Self::Upper => name.to_uppercase(),
            Self::Lower => name.to_lowercase(),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "tests")]
mod tests {
    use super::NameFold;

    #[test]
    fn each_fold_stores_a_name_its_own_way() {
        assert_eq!(NameFold::Exact.apply("Order_Id"), "Order_Id");
        assert_eq!(NameFold::Upper.apply("order_id"), "ORDER_ID");
        assert_eq!(NameFold::Lower.apply("Order_ID"), "order_id");
        assert_eq!(NameFold::Upper.apply("ação"), "AÇÃO");
        assert_eq!(NameFold::default(), NameFold::Exact);
    }

    #[test]
    fn a_fold_is_plain_data_for_a_plan_request() {
        assert_eq!(
            serde_json::to_string(&NameFold::Upper).unwrap(),
            "\"upper\""
        );
        let back: NameFold = serde_json::from_str("\"lower\"").unwrap();
        assert_eq!(back, NameFold::Lower);
    }
}
