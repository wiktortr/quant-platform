//! Client-side registration preparation. Network operations are implemented in M6.
use market_protocol::RegisterInstrument;
use market_types::{DomainError, InstrumentMetadata};

/// Validate caller-supplied registration before serializing a network request.
pub fn prepare_registration(
    uuid: &str,
    price_scale: u8,
    quantity_scale: u8,
) -> Result<RegisterInstrument, DomainError> {
    let command = RegisterInstrument {
        uuid: uuid.into(),
        price_scale,
        quantity_scale,
    };
    let metadata = InstrumentMetadata::try_from(command)?;
    Ok(metadata.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn registration_uses_domain_validation() {
        let id = "019b2a1c-7f10-7000-8000-123456789abc";
        assert_eq!(prepare_registration(id, 8, 6).unwrap().uuid, id);
        assert!(prepare_registration(id, 19, 6).is_err());
        assert!(prepare_registration("invalid", 8, 6).is_err());
    }
}
