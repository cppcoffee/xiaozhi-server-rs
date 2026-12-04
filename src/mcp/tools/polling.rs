use anyhow::{ensure, Result};
use serde_json::{Map, Value};

pub(super) const NAME: &str = "self.device.set_poll_interval";

pub(super) fn validate_args(args: &Map<String, Value>) -> Result<()> {
    ensure!(
        args.len() == 2
            && args
                .get("source")
                .and_then(Value::as_str)
                .is_some_and(|source| {
                    matches!(source, "weather" | "sensor" | "wifi_rssi" | "battery")
                })
            && args
                .get("seconds")
                .and_then(Value::as_u64)
                .is_some_and(|seconds| { seconds > 0 && seconds <= i32::MAX as u64 }),
        "polling requires a known source and positive integer seconds"
    );
    Ok(())
}

pub(super) fn validate_result(data: &Value, args: &Map<String, Value>) -> Result<()> {
    ensure!(
        data["saved"] == true
            && data.get("source") == args.get("source")
            && data.get("seconds") == args.get("seconds"),
        "device did not confirm the requested polling interval"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn poll_interval_checks_integer_args_and_device_acknowledgement() {
        for value in [
            json!(30.5),
            json!("30"),
            json!(true),
            json!(0),
            json!(4294967296u64),
        ] {
            let args = json!({"source":"wifi_rssi", "seconds":value});
            assert!(validate_args(args.as_object().unwrap()).is_err());
        }
        let args = json!({"source":"weather", "seconds":900});
        let args = args.as_object().unwrap();
        assert!(validate_args(args).is_ok());
        for data in [
            json!({"source":"weather","seconds":901,"saved":true}),
            json!({"source":"sensor","seconds":900,"saved":true}),
            json!({"source":"weather","seconds":900,"saved":false}),
        ] {
            assert!(validate_result(&data, args).is_err());
        }
        assert!(validate_result(
            &json!({"source":"weather","seconds":900,"saved":true}),
            args
        )
        .is_ok());
    }
}
