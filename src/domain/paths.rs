use globset::GlobBuilder;

use super::ValidationError;

/// Validates Windows path components before the host's path parser can normalize aliases.
pub(crate) fn relative_components(path: &str, pattern: bool) -> Result<Vec<&str>, ()> {
    let parts: Vec<_> = path.split(['/', '\\']).collect();
    for part in &parts {
        if part.is_empty()
            || *part == "."
            || *part == ".."
            || part.ends_with(['.', ' '])
            || part.chars().any(|ch| {
                ch.is_control()
                    || matches!(ch, ':' | '<' | '>' | '"' | '|')
                    || (!pattern && matches!(ch, '?' | '*'))
            })
            || is_windows_device(part)
        {
            return Err(());
        }
    }
    Ok(parts)
}

fn is_windows_device(component: &str) -> bool {
    let stem = component.split('.').next().unwrap_or(component).trim_end();
    let stem = stem.to_ascii_uppercase();
    matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) || stem
        .strip_prefix("COM")
        .or_else(|| stem.strip_prefix("LPT"))
        .is_some_and(|suffix| {
            matches!(
                suffix,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
}

pub(crate) fn validate_repo_pattern(
    pattern: &str,
    field: &'static str,
) -> Result<(), ValidationError> {
    let parts = relative_components(pattern, true)
        .map_err(|_| ValidationError::new(field, "invalid relative path pattern"))?;
    GlobBuilder::new(&parts.join("/"))
        .literal_separator(true)
        .case_insensitive(true)
        .build()
        .map_err(|_| ValidationError::new(field, "invalid glob"))?;
    Ok(())
}
