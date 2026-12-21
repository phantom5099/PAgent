use std::{
    ffi::{OsStr, OsString},
    fs,
    path::Path,
};

use tempfile::tempdir;

use super::{ConfigError, DataDir, LogFilterConfig, load_app_config, load_config};

#[cfg(windows)]
fn invalid_utf8_os_string() -> OsString {
    use std::os::windows::ffi::OsStringExt;
    OsString::from_wide(&[0xD800])
}

#[cfg(unix)]
fn invalid_utf8_os_string() -> OsString {
    use std::os::unix::ffi::OsStringExt;
    OsString::from_vec(vec![0xFF])
}

#[test]
fn data_dir_uses_the_override_or_the_system_home() {
    let custom = DataDir::discover(Some(OsStr::new("  custom path  "))).unwrap();
    assert_eq!(custom.root(), Path::new("custom path"));

    let raw = invalid_utf8_os_string();
    assert_eq!(
        DataDir::discover(Some(&raw)).unwrap().root(),
        Path::new(&raw)
    );

    let default = DataDir::discover(Some(OsStr::new("   ")));
    match std::env::home_dir() {
        Some(home) if !home.as_os_str().is_empty() => {
            assert_eq!(default.unwrap().root(), home.join(".pagent"));
        }
        Some(_) | None => assert!(matches!(default, Err(ConfigError::HomeUnavailable))),
    }
}

#[test]
fn sdk_requires_an_explicit_directory_and_preserves_the_path() {
    for blank in ["", " \t "] {
        assert!(matches!(
            load_app_config(Some(Path::new(blank))),
            Err(ConfigError::HomeUnavailable)
        ));
    }
    let path = Path::new("  data");
    assert_eq!(DataDir::explicit(path).unwrap().root(), path);
}

#[test]
fn load_app_config_defaults_when_config_yaml_missing_or_blank() {
    let temp = tempdir().unwrap();
    let cfg = load_app_config(Some(temp.path())).unwrap();
    assert_eq!(cfg.data_dir().root(), temp.path());
    assert_eq!(cfg.log_filter(), &LogFilterConfig::Default);

    fs::write(temp.path().join("config.yaml"), "   \n\t\n").unwrap();
    let blank = load_app_config(Some(temp.path())).unwrap();
    assert_eq!(blank.log_filter(), &LogFilterConfig::Default);
    assert_eq!(blank.default_model(), None);
    assert_eq!(blank.compaction_model(), None);

    fs::write(temp.path().join("config.yaml"), "# comment only\n---\n~\n").unwrap();
    let null_doc = load_app_config(Some(temp.path())).unwrap();
    assert_eq!(null_doc.log_filter(), &LogFilterConfig::Default);
}

#[test]
fn load_app_config_merges_yaml_and_env_log_filter() {
    let temp = tempdir().unwrap();
    fs::write(
        temp.path().join("config.yaml"),
        "logLevel: debug\ndefaultModel: \" openai/gpt-5.4 \"\ncompactionModel: deepseek/deepseek-flash\n",
    )
    .unwrap();

    let from_file = load_app_config(Some(temp.path())).unwrap();
    assert_eq!(
        from_file.log_filter(),
        &LogFilterConfig::Configured("debug".to_owned())
    );
    assert_eq!(from_file.default_model(), Some("openai/gpt-5.4"));
    assert_eq!(
        from_file.compaction_model(),
        Some("deepseek/deepseek-flash")
    );

    let blank_env = load_config(from_file.data_dir().clone(), Some(OsStr::new("   "))).unwrap();
    assert_eq!(
        blank_env.log_filter(),
        &LogFilterConfig::Configured("debug".to_owned())
    );

    let from_env = load_config(
        from_file.data_dir().clone(),
        Some(OsStr::new("warn,pagent=trace")),
    )
    .unwrap();
    assert_eq!(
        from_env.log_filter(),
        &LogFilterConfig::Configured("warn,pagent=trace".to_owned())
    );

    fs::write(temp.path().join("config.yaml"), "logLevel: \"   \"\n").unwrap();
    let blank_level = load_app_config(Some(temp.path())).unwrap();
    assert_eq!(blank_level.log_filter(), &LogFilterConfig::Default);
}

#[test]
fn load_web_search_from_yaml_respects_explicit_selection_and_disabled_state() {
    let temp = tempdir().unwrap();
    let load = |web: &str| {
        fs::write(temp.path().join("config.yaml"), web).unwrap();
        load_app_config(Some(temp.path())).unwrap()
    };
    let absent = load("");
    assert_eq!(absent.web(), load("web: {}").web());
    assert_eq!(absent.web(), load("web:\n  search: disabled").web());
    let selected = load("web:\n  search:\n    primary: deepseek\n    fallbacks: [brave]");
    assert_ne!(selected.web(), absent.web());
    assert_eq!(
        selected.web(),
        load("web:\n  search:\n    primary: deepseek\n    fallbacks: [deepseek, brave, brave]")
            .web()
    );
}

#[test]
fn load_app_config_reports_invalid_env_utf8_invalid_yaml_and_read_error() {
    let temp = tempdir().unwrap();

    let bad_utf8 = invalid_utf8_os_string();
    let cfg = load_config(DataDir::explicit(temp.path()).unwrap(), Some(&bad_utf8)).unwrap();
    assert_eq!(cfg.log_filter(), &LogFilterConfig::InvalidEnvUtf8);

    for invalid in [
        "logLevel: [unclosed",
        "logLevel: [a, b]",
        "unknownKey: true",
        "maxStopContinuations: -1",
        "transcription:\n  driver: unknown",
        "transcription:\n  baseUrl: https://other.example/v1",
        "web:\n  search:\n    primary: unknown",
        "web:\n  search:\n    primary: brave\n    providers:\n      brave:\n        baseUrl: https://other.example/v1",
    ] {
        fs::write(temp.path().join("config.yaml"), invalid).unwrap();
        let err = load_app_config(Some(temp.path())).unwrap_err();
        assert!(matches!(err, ConfigError::InvalidYaml { .. }));
    }

    let dir_case = tempdir().unwrap();
    fs::create_dir(dir_case.path().join("config.yaml")).unwrap();
    let read_err = load_app_config(Some(dir_case.path())).unwrap_err();
    assert!(matches!(read_err, ConfigError::ReadFailed { .. }));
}
