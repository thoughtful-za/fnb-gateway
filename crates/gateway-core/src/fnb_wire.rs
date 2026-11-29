//! Wire types for the RMB/FNB Transaction History API v2 response (OpenAPI 1.0.5, `Report`).
//! Every field is optional on the wire because the YAML marks none of them required; the
//! parser in [`crate::txn::ParsedEntry`] decides what is mandatory for us.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    #[serde(default)]
    pub entry: Vec<Entry>,
    #[serde(
        rename = "groupHeader",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub group_header: Option<GroupHeader>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupHeader {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pagination: Option<Pagination>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pagination {
    #[serde(
        rename = "lastPageIndicator",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_page_indicator: Option<bool>,
    #[serde(
        rename = "lastItemKey",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_item_key: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DateWrap {
    #[serde(rename = "Date", default, skip_serializing_if = "Option::is_none")]
    pub date: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireAmount {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amount: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireAvailability {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amount: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
    #[serde(
        rename = "creditDebitIndicator",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub credit_debit_indicator: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemittanceInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unstructured: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reference {
    #[serde(
        rename = "endToEndId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub end_to_end_id: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransactionDetails {
    #[serde(
        rename = "remittanceInfo",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub remittance_info: Option<RemittanceInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<Reference>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryDetails {
    #[serde(
        rename = "transactionDetails",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub transaction_details: Option<TransactionDetails>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    #[serde(rename = "entryId", default, skip_serializing_if = "Option::is_none")]
    pub entry_id: Option<String>,
    #[serde(
        rename = "bookingDate",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub booking_date: Option<DateWrap>,
    #[serde(rename = "valueDate", default, skip_serializing_if = "Option::is_none")]
    pub value_date: Option<DateWrap>,
    #[serde(
        rename = "entryDetails",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub entry_details: Option<EntryDetails>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub amount: Option<WireAmount>,
    #[serde(
        rename = "creditDebitIndicator",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub credit_debit_indicator: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub availability: Option<WireAvailability>,
}

impl Entry {
    pub fn remittance(&self) -> Option<&str> {
        self.entry_details
            .as_ref()?
            .transaction_details
            .as_ref()?
            .remittance_info
            .as_ref()?
            .unstructured
            .as_deref()
    }

    pub fn end_to_end_id(&self) -> Option<&str> {
        self.entry_details
            .as_ref()?
            .transaction_details
            .as_ref()?
            .reference
            .as_ref()?
            .end_to_end_id
            .as_deref()
    }

    /// Convenience constructor used by the mock feed and tests.
    #[allow(clippy::too_many_arguments)]
    pub fn build(
        entry_id: &str,
        booking_date: &str,
        value_date: &str,
        amount: &str,
        cdi: &str,
        remittance: Option<&str>,
        end_to_end_id: Option<&str>,
        availability: &str,
        availability_cdi: &str,
    ) -> Entry {
        Entry {
            entry_id: Some(entry_id.to_string()),
            booking_date: Some(DateWrap {
                date: Some(booking_date.to_string()),
            }),
            value_date: Some(DateWrap {
                date: Some(value_date.to_string()),
            }),
            entry_details: Some(EntryDetails {
                transaction_details: Some(TransactionDetails {
                    remittance_info: Some(RemittanceInfo {
                        unstructured: remittance.map(str::to_string),
                    }),
                    reference: Some(Reference {
                        end_to_end_id: end_to_end_id.map(str::to_string),
                    }),
                }),
            }),
            amount: Some(WireAmount {
                amount: Some(amount.to_string()),
                currency: Some("ZAR".to_string()),
            }),
            credit_debit_indicator: Some(cdi.to_string()),
            availability: Some(WireAvailability {
                amount: Some(availability.to_string()),
                currency: Some("ZAR".to_string()),
                credit_debit_indicator: Some(availability_cdi.to_string()),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_spec_shaped_report() {
        let json = r#"{
          "entry": [{
            "entryId": "123456789012345",
            "bookingDate": {"Date": "2026-11-27"},
            "valueDate": {"Date": "2026-11-27"},
            "entryDetails": {"transactionDetails": {
              "remittanceInfo": {"unstructured": "c3-ab2k-14"},
              "reference": {"endToEndId": "E2E1"}}},
            "amount": {"amount": "250.00", "currency": "ZAR"},
            "creditDebitIndicator": "CREDIT",
            "availability": {"amount": "10250.00", "currency": "ZAR", "creditDebitIndicator": "CREDIT"}
          }],
          "groupHeader": {"pagination": {"lastPageIndicator": true, "lastItemKey": "202301010001"}}
        }"#;
        let r: Report = serde_json::from_str(json).unwrap();
        assert_eq!(r.entry.len(), 1);
        assert_eq!(r.entry[0].remittance(), Some("c3-ab2k-14"));
        assert_eq!(r.entry[0].end_to_end_id(), Some("E2E1"));
        let p = r.group_header.unwrap().pagination.unwrap();
        assert_eq!(p.last_page_indicator, Some(true));
    }

    #[test]
    fn tolerates_missing_fields() {
        let r: Report = serde_json::from_str(r#"{"entry":[{}]}"#).unwrap();
        assert_eq!(r.entry[0].remittance(), None);
        let r: Report = serde_json::from_str(r#"{}"#).unwrap();
        assert!(r.entry.is_empty());
    }
}
