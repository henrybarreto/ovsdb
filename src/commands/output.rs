use crate::commands::error::Error;
use std::io::Write;

pub fn print_lines(lines: &[String]) {
    let mut stdout = std::io::stdout().lock();
    for line in lines {
        writeln!(stdout, "{line}").ok();
    }
}

pub fn print_json<T: serde::Serialize>(value: &T, pretty: bool) -> Result<(), Error> {
    let mut stdout = std::io::stdout().lock();
    if pretty {
        writeln!(stdout, "{}", serde_json::to_string_pretty(value)?)?;
    } else {
        writeln!(stdout, "{}", serde_json::to_string(value)?)?;
    }
    Ok(())
}
