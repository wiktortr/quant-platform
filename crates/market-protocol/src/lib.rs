//! Version-one transport-neutral contracts.
pub mod candles;
pub mod metadata;
pub mod wire;
pub use candles::*;
use market_types::{DomainError, InstrumentMetadata};
pub use metadata::*;
use serde::{Deserialize, Serialize};
pub use wire::*;

pub const API_VERSION: &str = "v1";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterInstrument {
    pub uuid: String,
    pub price_scale: u8,
    pub quantity_scale: u8,
}
impl TryFrom<RegisterInstrument> for InstrumentMetadata {
    type Error = DomainError;
    fn try_from(value: RegisterInstrument) -> Result<Self, Self::Error> {
        Ok(Self {
            uuid: value.uuid.parse()?,
            price_scale: market_types::Scale::new(value.price_scale)?,
            quantity_scale: market_types::Scale::new(value.quantity_scale)?,
        })
    }
}
impl From<InstrumentMetadata> for RegisterInstrument {
    fn from(value: InstrumentMetadata) -> Self {
        Self {
            uuid: value.uuid.to_string(),
            price_scale: value.price_scale.get(),
            quantity_scale: value.quantity_scale.get(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn metadata_contract_roundtrip_and_validation() {
        let source =
            "uuid = '019b2a1c-7f10-7000-8000-123456789abc'\nprice_scale = 8\nquantity_scale = 6\n";
        let command: RegisterInstrument = toml::from_str(source).unwrap();
        let metadata = InstrumentMetadata::try_from(command.clone()).unwrap();
        assert_eq!(RegisterInstrument::from(metadata), command);
        assert_eq!(
            toml::from_str::<RegisterInstrument>(&toml::to_string(&command).unwrap()).unwrap(),
            command
        );
        assert!(toml::from_str::<RegisterInstrument>(&format!("{source}unexpected = 1")).is_err());
        assert!(
            InstrumentMetadata::try_from(RegisterInstrument {
                price_scale: 19,
                ..command
            })
            .is_err()
        );
    }
}
